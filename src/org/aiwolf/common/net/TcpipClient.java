package org.aiwolf.common.net;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

import org.aiwolf.common.data.Player;
import org.aiwolf.common.data.Role;
import org.aiwolf.common.data.Talk;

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

	// Queue to hold results produced by asynchronous TALK tasks.
	// capacity = 1 so a producing task blocks if previous result hasn't been consumed.
	private final BlockingQueue<String> talkQueue = new LinkedBlockingQueue<>(1);

	// Executor for running TALK tasks sequentially (ensures player.update/talk are called in request order).
	private ExecutorService talkExecutor;

	// Keep reference to the currently submitted task (optional, used for cancel)
	private Future<?> lastTalkTaskFuture;

	// talk timeout in milliseconds
	private volatile long talkTimeoutMs = 100; // set default as appropriate

	// Indicates whether the last TALK we returned was the player's timely response (true) or we returned SKIP (false).
	private volatile boolean lastTalkReturnedWithinTimeout = true;

	/**
	 * Set talk timeout in milliseconds.
	 */
	public void setTalkTimeoutMs(long ms) {
		this.talkTimeoutMs = ms;
	}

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
			// Ensure talk worker is stopped when socket loop ends.
			stopTalkWorkerAndCancel(true);
			if (executor != null && !executor.isShutdown()) {
				executor.shutdown();
				executor = null; // clear reference
			}
		}
	}

	/**
	 * Submit a TALK task that will call player.update(gameInfo) and player.talk(),
	 * then put the result into talkQueue. Tasks are executed sequentially because
	 * talkExecutor is single-threaded.
	 */
	private synchronized void submitTalkRequest(final GameInfo gi) {
		if (player == null) {
			return;
		}
		if (talkExecutor == null || talkExecutor.isShutdown() || talkExecutor.isTerminated()) {
			// single-thread executor to preserve order and ensure only one player.talk() runs at a time
			talkExecutor = Executors.newSingleThreadExecutor(r -> {
				Thread t = new Thread(r, "TcpipClient-TalkWorker");
				t.setDaemon(true);
				return t;
			});
		}

		// Submit the task; store the future so we can attempt cancellation if needed.
		lastTalkTaskFuture = talkExecutor.submit(() -> {
			String res = null;
			try {
				// Update game info and call talk. This may block.
				player.update(gi);
				res = player.talk();
				if (res == null) {
					res = Talk.SKIP;
				}
			} catch (Throwable t) {
				// Ensure exceptions don't break the executor loop; convert to SKIP.
				logger.log(Level.WARNING, "Exception in talk task", t);
				res = Talk.SKIP;
			}
			try {
				// Block if talkQueue already contains an unconsumed result.
				talkQueue.put(res);
			} catch (InterruptedException ie) {
				// If interrupted while putting, restore interrupt flag and exit the task.
				Thread.currentThread().interrupt();
			}
		});
	}

	/**
	 * Stop talk executor. If cancelNow=true, attempt to interrupt running tasks.
	 */
	private synchronized void stopTalkWorkerAndCancel(boolean cancelNow) {
		if (talkExecutor == null) {
			return;
		}
		try {
			if (cancelNow) {
				// interrupt running tasks
				talkExecutor.shutdownNow();
				// also try to cancel last submitted task if present
				if (lastTalkTaskFuture != null && !lastTalkTaskFuture.isDone()) {
					lastTalkTaskFuture.cancel(true);
				}
			} else {
				talkExecutor.shutdown();
			}
		} catch (Exception e) {
			logger.log(Level.FINE, "Error stopping talk executor", e);
		} finally {
			talkExecutor = null;
			lastTalkTaskFuture = null;
			// clear pending produced talk(s) if you want to discard them on stop
			talkQueue.clear();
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
			// If the last TALK we returned was a SKIP (player's response remained unused),
			// cancel the talk worker thread so player.talk() is interrupted. Player implementation
			// must handle interruption/cancellation.
			if (!lastTalkReturnedWithinTimeout) {
				// Attempt to interrupt currently running task(s) and shut down executor.
				stopTalkWorkerAndCancel(true);
			}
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
			// NOTE: The TALK processing (player.update + player.talk) is executed asynchronously
			// by submitTalkRequest. We do NOT call player.update() synchronously here.

			// Submit a TALK task that will run player.update(gameInfo) and player.talk()
			submitTalkRequest(gameInfo);

			// Wait up to talkTimeoutMs milliseconds for a result produced by tasks.
			String talkResp = null;
			try {
				talkResp = talkQueue.poll(talkTimeoutMs, TimeUnit.MILLISECONDS);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}

			if (talkResp != null) {
				// Player produced within T(ms).
				lastTalkReturnedWithinTimeout = true;
				returnObject = talkResp;
			} else {
				// Timeout: immediately return SKIP, task continues running in background and
				// will put its result into talkQueue for the next TALK request.
				lastTalkReturnedWithinTimeout = false;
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
		stopTalkWorkerAndCancel(true);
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
