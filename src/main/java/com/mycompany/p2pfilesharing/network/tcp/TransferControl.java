package com.mycompany.p2pfilesharing.network.tcp;

import java.io.*;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Điều khiển một phiên truyền; việc hủy không đóng dịch vụ TCP của ứng dụng. */
public abstract class TransferControl {
    protected volatile boolean cancelled;
    protected volatile boolean paused;
    protected volatile boolean running;
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
    protected final Object pauseLock = new Object();

    protected Socket track(Socket socket) throws IOException {
        sockets.add(socket);
        if (cancelled) { release(socket); throw new InterruptedIOException("Đã hủy truyền tải"); }
        return socket;
    }
    protected void release(Socket socket) {
        sockets.remove(socket);
        try { socket.close(); } catch (IOException ignored) { }
    }
    protected void checkCancelled() throws InterruptedIOException {
        if (cancelled || Thread.currentThread().isInterrupted()) throw new InterruptedIOException("Đã hủy truyền tải");
    }
    protected void awaitActive() throws IOException {
        synchronized (pauseLock) {
            while (paused && !cancelled) {
                try { pauseLock.wait(); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new InterruptedIOException("Đã hủy truyền tải"); }
            }
        }
        checkCancelled();
    }
    public void pause() { if (running) paused = true; }
    public void resume() { synchronized (pauseLock) { paused = false; pauseLock.notifyAll(); } }
    public void stop() {
        cancelled = true; resume();
        for (Socket socket : sockets) release(socket);
    }
    public boolean isPaused() { return paused; }
    public boolean isCancelled() { return cancelled; }
    public boolean isRunning() { return running; }
}
