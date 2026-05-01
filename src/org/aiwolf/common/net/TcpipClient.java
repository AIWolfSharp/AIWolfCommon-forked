package org.aiwolf.common.net;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.aiwolf.common.AIWolfRuntimeException;
import org.aiwolf.common.data.Player;
import org.aiwolf.common.data.Role;
import org.aiwolf.common.data.Talk;

/**
 * Client Using TCP/IP Connection
 * 
 * @author tori and otsuki
 *
 */
public class TcpipClient implements GameClient {

	String host;
	int port;

	Socket socket;

	Player player;
	Role requestRole;

	boolean isRunning;
	boolean isConnecting;

	GameInfo lastGameInfo;

	String playerName;

	private final ExecutorService socketExecutor;
	private final ExecutorService talkExecutor;

	private volatile Future<String> runningTalkFuture;
	private volatile long runningTalkStartNanos;

	private volatile long dailyTalkUsedNanos;
	private volatile long predictedTalkNanos = TimeUnit.MILLISECONDS.toNanos(50); // initial guess
	private volatile int budgetDay = -1;

	private volatile int responseLimitMillis = 100; // fallback
	private volatile long dailyTalkBudgetNanos = TimeUnit.MILLISECONDS.toNanos(1000); // example budget

	/**
	 * Full constructor with optional role and limits.
	 *
	 * @param host                  server host
	 * @param port                  server port
	 * @param requestRole           requested role (nullable)
	 * @param responseLimitMillis   response wait limit in milliseconds (>0)
	 * @param dailyTalkBudgetMillis daily talk budget in milliseconds (>=0)
	 */
	public TcpipClient(String host, int port, Role requestRole, int responseLimitMillis, long dailyTalkBudgetMillis) {
		this.host = host;
		this.port = port;
		this.requestRole = requestRole;
		this.responseLimitMillis = responseLimitMillis > 0 ? responseLimitMillis : this.responseLimitMillis;
		this.dailyTalkBudgetNanos = TimeUnit.MILLISECONDS.toNanos(Math.max(0L, dailyTalkBudgetMillis));
		isRunning = false;
		socketExecutor = Executors.newSingleThreadExecutor();
		talkExecutor = Executors.newSingleThreadExecutor();
	}

	/**
	 * 
	 * @param host
	 * @param port
	 */
	public TcpipClient(String host, int port) {
		this(host, port, null, 100, 1000);
	}

	/**
	 * 
	 * @param host
	 * @param port
	 * @param requestRole
	 */
	public TcpipClient(String host, int port, Role requestRole) {
		this(host, port, requestRole, 100, 1000);
	}

	public boolean connect(Player player) {
		this.player = player;

		try {
			// Create a socket and connect to the server.
			socket = new Socket();
			socket.connect(new InetSocketAddress(host, port));
			isConnecting = true;

			socketExecutor.submit(() -> runSocketLoop());

			return true;

		} catch (Exception e) {
			e.printStackTrace();
			isConnecting = false;
			return false;
		}

	}

	public void runSocketLoop() {

		try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream()));
				BufferedReader br = new BufferedReader(new InputStreamReader(socket.getInputStream()))) {
			String line;
			while ((line = br.readLine()) != null) {
				Packet packet = DataConverter.getInstance().toPacket(line);

				Object obj = receive(packet);
				if (packet.getRequest().hasReturn()) {
					if (obj == null) {
						bw.append("\n");
					} else if (obj instanceof String) {
						bw.append(obj + "\n");
					} else {
						bw.append(DataConverter.getInstance().convert(obj) + "\n");
					}
					bw.flush();
				}
			}
		} catch (IOException e) {
			if (isConnecting) {
				isConnecting = false;
				if (isRunning()) {
					isRunning = false;
					throw new AIWolfRuntimeException(e);
				}
			}
		} finally {
			cancelRunningTalkTask();
			talkExecutor.shutdownNow();
			socketExecutor.shutdown();
		}
	}

	/*
	 * /* (Non-Javadoc)
	 *
	 * @see org.aiwolf.server.sc.LocalConnectServer#recieve(org.aiwolf.server.sc.Packet)
	 */
	@Override
	public Object receive(Packet packet) {

		GameInfo gameInfo = lastGameInfo;
		GameSetting gameSetting = packet.getGameSetting();

		if (packet.getGameInfo() != null) {
			gameInfo = packet.getGameInfo().toGameInfo();
			lastGameInfo = gameInfo;
		}

		if (packet.getTalkHistory() != null) {
			Talk lastTalk = null;
			if (gameInfo.getTalkList() != null && !gameInfo.getTalkList().isEmpty()) {
				lastTalk = gameInfo.getTalkList().get(gameInfo.getTalkList().size() - 1);
			}
			for (TalkToSend talk : packet.getTalkHistory()) {
				if (isAfter(talk, lastTalk)) {
					gameInfo.talkList.add(talk.toTalk());
				}
			}
		}

		if (packet.getWhisperHistory() != null) {
			Talk lastWhisper = null;
			if (gameInfo.getWhisperList() != null && !gameInfo.getWhisperList().isEmpty()) {
				lastWhisper = gameInfo.getWhisperList().get(gameInfo.getWhisperList().size() - 1);
			}
			for (TalkToSend whisper : packet.getWhisperHistory()) {
				if (isAfter(whisper, lastWhisper)) {
					gameInfo.whisperList.add(whisper.toTalk());
				}
			}
		}

		Object returnObject = null;
		switch (packet.getRequest()) {
		case INITIALIZE:
			isRunning = true;
			player.initialize(gameInfo, gameSetting);
			break;
		case DAILY_INITIALIZE:
			player.update(gameInfo);
			player.dayStart();
			resetDailyTalkBudgetIfNeeded(gameInfo);
			break;
		case DAILY_FINISH:
			cancelRunningTalkTask();
			player.update(gameInfo);
			break;
		case NAME:
			if (playerName == null) {
				returnObject = player.getName();
				if (returnObject == null) {
					returnObject = player.getClass().getName();
				}
			} else {
				returnObject = playerName;
			}
			break;
		case ROLE:
			if (requestRole != null) {
				returnObject = requestRole.toString();
			} else {
				returnObject = "none";
			}
			break;
		case ATTACK:
			player.update(gameInfo);
			returnObject = player.attack();
			break;
		case TALK:
			resetDailyTalkBudgetIfNeeded(gameInfo);

			if (isDailyBudgetExceededPrediction()) {
				cancelRunningTalkTask();
				returnObject = Talk.SKIP;
				break;
			}

			if (runningTalkFuture == null) {
				final GameInfo gi = gameInfo;
				runningTalkStartNanos = System.nanoTime();
				runningTalkFuture = talkExecutor.submit(() -> {
					// heavy work runs outside socket thread
					player.update(gi);
					String t = player.talk();
					return t == null ? Talk.SKIP : t;
				});
			}

			try {
				String result = runningTalkFuture.get(responseLimitMillis, TimeUnit.MILLISECONDS);
				long elapsed = Math.max(0L, System.nanoTime() - runningTalkStartNanos);
				onTalkTaskFinished(elapsed);
				returnObject = result;
			} catch (TimeoutException e) {
				// keep running and return quickly
				returnObject = Talk.SKIP;
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				returnObject = Talk.SKIP;
			} catch (ExecutionException | CancellationException e) {
				runningTalkFuture = null;
				runningTalkStartNanos = 0L;
				returnObject = Talk.SKIP;
			}
			break;
		case WHISPER:
			player.update(gameInfo);
			returnObject = player.whisper();
			if (returnObject == null) {
				returnObject = Talk.SKIP;
			}
			break;
		case DIVINE:
			player.update(gameInfo);
			returnObject = player.divine();
			break;
		case GUARD:
			player.update(gameInfo);
			returnObject = player.guard();
			break;
		case VOTE:
			player.update(gameInfo);
			returnObject = player.vote();
			break;
		case FINISH:
			cancelRunningTalkTask();
			player.update(gameInfo);
			finish();
			break;
		default:
			break;
		}
		return returnObject;
	}

	/**
	 * Check is talk after lastTalk.<br>
	 * If it is same, return false;
	 * 
	 * @param talk
	 * @param lastTalk
	 * @return
	 */
	private boolean isAfter(TalkToSend talk, Talk lastTalk) {
		if (lastTalk != null) {
			if (talk.getDay() < lastTalk.getDay()) {
				return false;
			}
			if (talk.getDay() == lastTalk.getDay() && talk.getIdx() <= lastTalk.getIdx()) {
				return false;
			}
		}
		return true;
	}

	protected void finish() {
		player.finish();
		isRunning = false;
	}

	/**
	 * @return host
	 */
	public String getHost() {
		return host;
	}

	/**
	 * @param host the host to set
	 */
	public void setHost(String host) {
		this.host = host;
	}

	/**
	 * @return port
	 */
	public int getPort() {
		return port;
	}

	/**
	 * @param port the port to set
	 */
	public void setPort(int port) {
		this.port = port;
	}

	/**
	 * @return requestRole
	 */
	public Role getRequestRole() {
		return requestRole;
	}

	/**
	 * @param requestRole the requestRole to set
	 */
	public void setRequestRole(Role requestRole) {
		this.requestRole = requestRole;
	}

	/**
	 * @return isRunning
	 */
	public boolean isRunning() {
		return isRunning;
	}

	/**
	 * @return isConnecting
	 */
	public boolean isConnecting() {
		return isConnecting;
	}

	/**
	 * @return name
	 */
	public String getName() {
		return playerName;
	}

	/**
	 * @param name the name to set
	 */
	public void setName(String name) {
		this.playerName = name;
	}

	private void resetDailyTalkBudgetIfNeeded(GameInfo gameInfo) {
		if (gameInfo != null && gameInfo.getDay() != budgetDay) {
			budgetDay = gameInfo.getDay();
			dailyTalkUsedNanos = 0L;
			runningTalkFuture = null;
			runningTalkStartNanos = 0L;
		}
	}

	private boolean isDailyBudgetExceededPrediction() {
		long currentPrediction = predictedTalkNanos;
		if (runningTalkFuture != null) {
			long elapsed = System.nanoTime() - runningTalkStartNanos;
			currentPrediction = Math.max(predictedTalkNanos, elapsed);
		}
		return dailyTalkUsedNanos + currentPrediction > dailyTalkBudgetNanos;
	}

	private void cancelRunningTalkTask() {
		Future<String> f = runningTalkFuture;
		if (f != null) {
			f.cancel(true); // interrupt worker thread
			long elapsed = Math.max(0L, System.nanoTime() - runningTalkStartNanos);
			dailyTalkUsedNanos += elapsed; // account consumed time
			runningTalkFuture = null;
			runningTalkStartNanos = 0L;
		}
	}

	private void onTalkTaskFinished(long elapsedNanos) {
		dailyTalkUsedNanos += elapsedNanos;
		// simple EWMA for next prediction
		predictedTalkNanos = (predictedTalkNanos * 7L + elapsedNanos) / 8L;
		runningTalkFuture = null;
		runningTalkStartNanos = 0L;
	}

}
