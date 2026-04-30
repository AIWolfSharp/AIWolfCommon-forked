package org.aiwolf.common.net;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;
import java.util.logging.Logger;

import org.aiwolf.common.data.Player;
import org.aiwolf.common.data.Role;
import org.aiwolf.common.data.Talk;

import net.arnx.jsonic.JSON;

/**
 * Client Using TCP/IP Connection
 * 
 * @author tori and otsuki
 *
 */
public class TcpipClient {

	private String host;
	private int port;

	private Socket socket;

	private Player player;
	private Role requestRole;

	private static final Logger logger = Logger.getLogger(TcpipClient.class.getName());

	private final AtomicBoolean isRunning = new AtomicBoolean(false);
	private final AtomicBoolean isConnecting = new AtomicBoolean(false);

	private volatile GameInfo lastGameInfo;

	private String playerName;

	private volatile ExecutorService executor;

	private static final long TALK_BUDGET_MS = 100L;

	// Dedicated worker for TALK update+talk
	private final ExecutorService talkExecutor = Executors.newSingleThreadExecutor();

	private volatile Future<String> runningTalkFuture;

	// Stores completed TALK result to be returned on next TALK request
	private final AtomicReference<String> deferredTalk = new AtomicReference<>(null);

	/**
	 * 
	 * @param host
	 * @param port
	 */
	public TcpipClient(String host, int port) {
		this.host = host;
		this.port = port;
		isRunning.set(false);
	}

	/**
	 * 
	 * @param host
	 * @param port
	 * @param requestRole
	 */
	public TcpipClient(String host, int port, Role requestRole) {
		this(host, port);
		this.requestRole = requestRole;
	}

	public boolean connect(Player player) {
		if (socket != null && !socket.isClosed()) {
			logger.warning("Already connected");
			return false;
		}
		if (player == null) {
			throw new IllegalArgumentException("player must not be null");
		}
		this.player = player;

		try {
			socket = new Socket();
			socket.connect(new InetSocketAddress(host, port));
			if (executor == null || executor.isShutdown() || executor.isTerminated()) {
				executor = Executors.newSingleThreadExecutor();
			}
			try {
				executor.submit(() -> {
					isConnecting.set(true);
					try {
						runSocketLoop();
					} finally {
						isConnecting.set(false);
					}
				});
			} catch (RejectedExecutionException e) {
				logger.log(Level.WARNING, "Failed to submit socket loop", e);
				safeCloseSocket();
				// Ensure executor created here is shutdown to avoid thread leak
				try {
					executor.shutdownNow();
				} catch (Exception ex) {
					logger.log(Level.FINE, "Error shutting down executor after failed submit", ex);
				} finally {
					executor = null;
				}
				return false;
			}
			return true;
		} catch (Exception e) {
			logger.log(Level.WARNING, "Failed to connect to " + host + ":" + port, e);
			safeCloseSocket();
			return false;
		}
	}

	private void safeCloseSocket() {
		try {
			if (socket != null && !socket.isClosed()) {
				socket.close();
			}
		} catch (IOException e) {
			logger.log(Level.FINE, "Error closing socket", e);
		} finally {
			socket = null;
		}
	}

	private void runSocketLoop() {
		try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
				BufferedReader br = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {
			String line;
			while ((line = br.readLine()) != null) {
				Packet packet;
				try {
					packet = DataConverter.getInstance().toPacket(line);
				} catch (Exception e) {
					logger.log(Level.WARNING, "Failed to parse packet: " + line, e);
					continue;
				}
				Object obj;
				try {
					obj = receive(packet);
				} catch (Throwable t) {
					logger.log(Level.WARNING, "Error processing packet: " + packet.getRequest(), t);
					obj = null;
				}
				if (packet.getRequest().hasReturn()) {
					String out;
					try {
						if (obj == null) {
							out = "";
						} else if (obj instanceof String) {
							out = (String) obj;
						} else {
							out = DataConverter.getInstance().convert(obj);
							if (out == null) {
								out = "";
							}
						}
					} catch (Exception e) {
						logger.log(Level.WARNING, "Failed to convert response for request " + packet.getRequest(), e);
						out = "";
					}
					try {
						bw.write(out);
						bw.newLine();
						bw.flush();
					} catch (IOException e) {
						logger.log(Level.WARNING, "Failed to write response to socket", e);
						break; // Exit loop to close connection
					}
				}
			}
		} catch (IOException e) {
			if (isConnecting.get()) {
				isConnecting.set(false);
			}
			logger.log(Level.INFO, "IO error in socket loop, closing connection", e);
			isRunning.set(false);
		} finally {
			safeCloseSocket();
			if (executor != null && !executor.isShutdown()) {
				executor.shutdown();
				executor = null; // clear reference
			}
			interruptRunningTalk();
			talkExecutor.shutdownNow();
		}
	}

	private Object receive(Packet packet) {
		if (packet == null) {
			logger.warning("Received null packet");
			return null;
		}
		GameInfo gameInfo = lastGameInfo;
		GameSetting gameSetting = packet.getGameSetting();

		if (packet.getGameInfo() != null) {
			gameInfo = packet.getGameInfo().toGameInfo();
			lastGameInfo = gameInfo;
		}
		if (gameInfo == null) {
			gameInfo = new GameInfo();
			lastGameInfo = gameInfo;
		}

		if (packet.getTalkHistory() != null) {
			Talk lastTalk = null;
			if (gameInfo.getTalkList() != null && !gameInfo.getTalkList().isEmpty()) {
				lastTalk = gameInfo.getTalkList().get(gameInfo.getTalkList().size() - 1);
			}
			for (TalkToSend talk : packet.getTalkHistory()) {
				if (isAfter(talk, lastTalk)) {
					gameInfo.getTalkList().add(talk.toTalk());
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
					gameInfo.getWhisperList().add(whisper.toTalk());
				}
			}
		}

		Object returnObject = null;
		switch (packet.getRequest()) {
		case INITIALIZE:
			isRunning.set(true);
			player.initialize(gameInfo, gameSetting);
			break;
		case DAILY_INITIALIZE:
			player.update(gameInfo);
			player.dayStart();
			break;
		case DAILY_FINISH:
			interruptRunningTalk();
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
			returnObject = handleTalkRequest(gameInfo);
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
			interruptRunningTalk();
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

	private void finish() {
		player.finish();
		isRunning.set(false);
	}

	private String normalizeTalk(String talk) {
		// Null means SKIP in AIWolf protocol
		return talk == null ? Talk.SKIP : talk;
	}

	private GameInfo copyGameInfo(GameInfo src) {
		// Deep copy to avoid concurrent mutation while background TALK is running
		return JSON.decode(JSON.encode(src), GameInfo.class);
	}

	private void collectFinishedTalkIfAny() {
		Future<String> f = runningTalkFuture;
		if (f == null || !f.isDone()) {
			return;
		}
		try {
			String result = normalizeTalk(f.get());
			deferredTalk.compareAndSet(null, result);
		} catch (CancellationException e) {
			// Task was cancelled (e.g., on DAILY_FINISH)
			deferredTalk.compareAndSet(null, Talk.SKIP);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			deferredTalk.compareAndSet(null, Talk.SKIP);
		} catch (ExecutionException e) {
			logger.log(Level.WARNING, "TALK task failed", e);
			deferredTalk.compareAndSet(null, Talk.SKIP);
		} finally {
			runningTalkFuture = null;
		}
	}

	private String handleTalkRequest(GameInfo gameInfo) {
		// Step 1: if previous long TALK finished, cache its result
		collectFinishedTalkIfAny();

		// Step 2: if there is deferred result, return it first
		String ready = deferredTalk.getAndSet(null);
		if (ready != null) {
			return ready;
		}

		// Step 3: if still running, return SKIP immediately
		Future<String> current = runningTalkFuture;
		if (current != null && !current.isDone()) {
			return Talk.SKIP;
		}

		// Step 4: start new TALK task
		final GameInfo snapshot = copyGameInfo(gameInfo);
		Future<String> started = talkExecutor.submit(() -> {
			player.update(snapshot);
			return normalizeTalk(player.talk());
		});
		runningTalkFuture = started;

		// Step 5: wait up to 100ms
		try {
			String result = started.get(TALK_BUDGET_MS, TimeUnit.MILLISECONDS);
			runningTalkFuture = null; // consumed in this TALK
			return result;
		} catch (TimeoutException e) {
			// Continue in background; caller returns SKIP now
			return Talk.SKIP;
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			return Talk.SKIP;
		} catch (ExecutionException e) {
			logger.log(Level.WARNING, "TALK task failed in budget window", e);
			runningTalkFuture = null;
			return Talk.SKIP;
		}
	}

	private void interruptRunningTalk() {
		Future<String> f = runningTalkFuture;
		if (f != null && !f.isDone()) {
			// Sends interrupt to player's TALK thread
			f.cancel(true);
		}
		runningTalkFuture = null;
		deferredTalk.set(null);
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
		return isRunning.get();
	}

	/**
	 * @return isConnecting
	 */
	public boolean isConnecting() {
		return isConnecting.get();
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

}
