package com.mycompany.p2pfilesharing;

import com.mycompany.p2pfilesharing.gui.*;
import com.mycompany.p2pfilesharing.model.*;
import com.mycompany.p2pfilesharing.network.tcp.*;
import com.mycompany.p2pfilesharing.network.udp.*;
import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/** Điều phối các thao tác giao diện, không chạy IO nặng trên EDT. */
public final class AppController implements MainFrameListener, AutoCloseable {
    private final MainFrameUI ui;
    private volatile AppSettings settings;
    private final Path settingsFile;
    private final SharedFileRegistry registry;
    private final BroadcastSender broadcastSender;
    private final BroadcastReceiver broadcastReceiver;
    private volatile FileReceiver receiver;
    private volatile FileSender sender;
    private volatile MultiSourceDownloader downloader;
    private final ExecutorService outgoing = Executors.newSingleThreadExecutor(r -> new Thread(r, "P2P-Send-Queue"));
    private final ExecutorService catalog = Executors.newSingleThreadExecutor(r -> new Thread(r, "P2P-Catalog"));
    private final ExecutorService background = Executors.newFixedThreadPool(4, r -> new Thread(r, "P2P-Requests"));
    private final AtomicBoolean sending = new AtomicBoolean(), receiving = new AtomicBoolean();
    private final AtomicInteger catalogVersion = new AtomicInteger(), searchVersion = new AtomicInteger();
    private volatile boolean cancelBatch, closed;
    private volatile Thread sendThread;
    private volatile PeerClient.CancelFlag downloadPreparation;
    private final Object admission = new Object();

    public AppController(MainFrameUI ui, AppSettings settings, int udpPort, Path settingsFile) throws IOException {
        this.ui = ui; this.settings = settings; this.settingsFile = settingsFile;
        Path cacheRoot = settingsFile.toAbsolutePath().getParent().resolve("cache"); Files.createDirectories(cacheRoot);
        registry = new SharedFileRegistry(Files.createTempDirectory(cacheRoot, "session-"));
        broadcastSender = new BroadcastSender(settings.peerName(), settings.tcpPort(), udpPort);
        broadcastReceiver = new BroadcastReceiver(settings.peerName(), settings.tcpPort(), udpPort);
        broadcastSender.setOnError(message -> ui.addLog("UDP gửi: " + message));
        broadcastReceiver.setOnError(message -> ui.addLog("UDP nhận: " + message));
        broadcastReceiver.setOnPeerListChanged(ui::setPeers);
    }
    public void start() throws IOException {
        settings.validateDirectory();
        receiver = makeReceiver(settings); receiver.start();
        ui.setListener(this); ui.setLocalSettings(settings.peerName(), settings.tcpPort(), settings.saveDirectory(), BroadcastSender.localIp());
        broadcastReceiver.start(); broadcastSender.start();
        ui.setNetworkAvailable(true);
        ui.addLog("Đã mở dịch vụ TCP " + settings.tcpPort() + ". Máy: " + settings.peerName());
    }
    private FileReceiver makeReceiver(AppSettings config) {
        FileReceiver service = new FileReceiver(config.tcpPort(), config.saveDirectory(), receiveEvents());
        service.setRegistry(registry);
        service.setReceiveAllowed(() -> { synchronized (admission) { return !closed && receiving.compareAndSet(false, true); } });
        service.setMessageListener(ui::addMessage);
        return service;
    }
    private FileReceiver.FileReceiverListener receiveEvents() { return receiveEvents(true); }
    private FileReceiver.FileReceiverListener receiveEvents(boolean releaseOnFinish) {
        return new FileReceiver.FileReceiverListener() {
            private String peer = "";
            public void onStart(String name, String source, long total, long offset) {
                peer = source; ui.beginTransfer(2, name, false, source);
                ui.addLog("Nhận " + name + " từ " + source + (offset > 0 ? "; tiếp tục từ " + offset + " byte" : ""));
                progress(name, offset, total, total == 0 ? 0 : (int) (offset * 100 / total), 0);
            }
            private void progress(String name, long bytes, long total, int percent, double speed) {
                ui.showTransfer(2, name, false, percent, MainFrameUI.formatSize(bytes) + " / " + MainFrameUI.formatSize(total)
                        + String.format(" (%.1f MB/s)", speed), peer);
            }
            public void onProgress(String name, long bytes, long total, int percent, double speed) { progress(name, bytes, total, percent, speed); }
            public void onPaused(String name, long bytes) { ui.setTransferPaused(2, true); }
            public void onResumed(String name, long bytes) { ui.setTransferPaused(2, false); }
            public void onCompleted(String name, File file, long total) {
                ui.completeTransfer(2, name); ui.addLog("Đã lưu: " + file.getAbsolutePath());
            }
            public void onStopped(String name, long bytes) { ui.failTransfer(2, name, "Đã lưu tiến độ " + bytes + " byte", true); }
            public void onError(String name, String message, Exception e) {
                if (name.isEmpty()) ui.addLog("Lỗi dịch vụ nhận: " + message);
                else ui.failTransfer(2, name, message + ". Tiến độ đã xác minh được giữ lại.", false);
            }
            public void onFinished() { if (releaseOnFinish) synchronized (admission) { receiving.set(false); } }
        };
    }
    @Override public void onFilesSelected(List<File> files) {
        int version = catalogVersion.incrementAndGet();
        catalog.submit(() -> {
            if (closed || version != catalogVersion.get()) return;
            List<SharedFileRegistry.Prepared> prepared = new ArrayList<>();
            for (File file : files) {
                if (closed || version != catalogVersion.get()) { prepared.forEach(SharedFileRegistry::dispose); return; }
                try { prepared.add(registry.prepare(file)); }
                catch (Exception e) { ui.addLog("Không chia sẻ được " + file.getName() + ": " + e.getMessage()); }
            }
            if (!closed && version == catalogVersion.get()) {
                registry.publish(prepared); ui.addLog("Đã công bố " + prepared.size() + " mục để các máy khác tìm và tải.");
            } else prepared.forEach(SharedFileRegistry::dispose);
        });
    }
    @Override public void onSendRequested(List<File> files, String name, String ip, int port) {
        synchronized (admission) {
            if (closed || files.isEmpty()) return;
            if (!sending.compareAndSet(false, true)) { ui.addLog("Đang gửi một lượt khác; hãy đợi hoặc dừng trước."); return; }
            cancelBatch = false;
            outgoing.submit(() -> {
                sendThread = Thread.currentThread();
                try {
                    for (File file : files) {
                        if (cancelBatch || closed || Thread.currentThread().isInterrupted()) break;
                        SharedFileRegistry.Prepared prepared = null;
                        ui.beginTransfer(1, file.getName(), true, name);
                        ui.addLog("Đang chuẩn bị " + file.getName() + "...");
                        try {
                            prepared = registry.prepare(file);
                            if (cancelBatch || closed) break;
                            sender = new FileSender(ip, port, prepared, settings.peerName(), sendEvents(name));
                            sender.run();
                        } catch (Exception e) { ui.failTransfer(1, file.getName(), e.getMessage(), cancelBatch); }
                        finally { sender = null; SharedFileRegistry.dispose(prepared); }
                    }
                    if (cancelBatch) ui.clearTransfer(1);
                } finally { sendThread = null; sending.set(false); }
            });
        }
    }
    private FileSender.FileSenderListener sendEvents(String target) {
        return new FileSender.FileSenderListener() {
            public void onStart(String name, long total, long offset) {
                ui.beginTransfer(1, name, true, target);
                ui.addLog("Gửi " + name + " tới " + target + (offset > 0 ? "; tiếp tục từ " + offset + " byte" : ""));
                onProgress(name, offset, total, total == 0 ? 0 : (int) (offset * 100 / total), 0);
            }
            public void onProgress(String name, long bytes, long total, int percent, double speed) {
                ui.showTransfer(1, name, true, percent, MainFrameUI.formatSize(bytes) + " / " + MainFrameUI.formatSize(total)
                        + String.format(" (%.1f MB/s)", speed), target);
            }
            public void onPaused(String name, long bytes) { ui.setTransferPaused(1, true); }
            public void onResumed(String name, long bytes) { ui.setTransferPaused(1, false); }
            public void onRetrying(String name, int attempt, String reason) { ui.addLog("Kết nối lại " + name + ", lần " + attempt + ": " + reason); }
            public void onCompleted(String name, long total) { ui.completeTransfer(1, name); }
            public void onStopped(String name, long bytes) { ui.failTransfer(1, name, "Đã lưu tiến độ ở máy nhận", true); }
            public void onError(String name, String message, Exception e) { ui.failTransfer(1, name, message, false); }
        };
    }
    private Peer peer(String display) {
        return broadcastReceiver.getPeers().stream().filter(p -> p.displayName().equals(display)).findFirst().orElse(null);
    }
    @Override public void onSearchFile(String keyword) {
        int version = searchVersion.incrementAndGet();
        List<Peer> peers = broadcastReceiver.getPeers();
        if (peers.isEmpty()) { ui.addLog("Chưa có máy nào online để tìm file."); return; }
        AtomicInteger left = new AtomicInteger(peers.size()), found = new AtomicInteger();
        for (Peer peer : peers) background.submit(() -> {
            try {
                List<SharedFile> results = PeerClient.search(peer, keyword);
                peer.setSharedFiles(results.stream().map(f -> f.manifest().fileName()).toList());
                if (version == searchVersion.get()) for (SharedFile result : results) { ui.addSearchResult(result); found.incrementAndGet(); }
            } catch (IOException e) { if (version == searchVersion.get()) ui.addLog("Không tìm được trên " + peer.displayName() + ": " + e.getMessage()); }
            finally { if (left.decrementAndGet() == 0 && version == searchVersion.get()) ui.addLog("Tìm thấy " + found + " kết quả cho \"" + keyword + "\"."); }
        });
    }
    @Override public void onDownloadRequested(SharedFile selected) {
        PeerClient.CancelFlag preparation = new PeerClient.CancelFlag();
        synchronized (admission) {
            if (closed || !receiving.compareAndSet(false, true)) { ui.addLog("Đang có một lượt nhận/tải; hãy đợi hoặc dừng trước."); return; }
            downloadPreparation = preparation;
        }
        ui.beginTransfer(2, selected.manifest().fileName(), false, "Đang tìm nguồn");
        background.submit(() -> {
            List<SharedFile> sources = new ArrayList<>(); sources.add(selected);
            try {
                for (Peer peer : broadcastReceiver.getPeers()) {
                    if (preparation.isCancelled()) throw new InterruptedIOException("Đã hủy tìm nguồn tải");
                    if (peer.key().equals(selected.peer().key())) continue;
                    try {
                        for (SharedFile candidate : PeerClient.search(peer, selected.manifest().fileName(), preparation))
                            if (selected.manifest().sameContent(candidate.manifest())) sources.add(candidate);
                    } catch (IOException ignored) { }
                }
                MultiSourceDownloader transfer;
                synchronized (admission) {
                    if (closed || preparation.isCancelled()) throw new InterruptedIOException("Đã hủy tải file");
                    transfer = new MultiSourceDownloader(sources, settings.saveDirectory(), receiveEvents(false));
                    downloader = transfer;
                }
                transfer.run();
            } catch (Exception e) { ui.failTransfer(2, selected.manifest().fileName(), e.getMessage(), preparation.isCancelled()); }
            finally {
                preparation.cancel();
                synchronized (admission) { downloader = null; downloadPreparation = null; receiving.set(false); }
            }
        });
    }
    @Override public void onPauseResume(int slot) {
        if (slot == 1) { FileSender transfer = sender; if (transfer != null) { if (transfer.isPaused()) transfer.resume(); else transfer.pause(); } }
        else {
            MultiSourceDownloader transfer = downloader;
            if (transfer != null) { if (transfer.isPaused()) transfer.resume(); else transfer.pause(); }
            else if (receiver != null) { if (receiver.isPaused()) receiver.resume(); else receiver.pause(); }
        }
    }
    @Override public void onStop(int slot) {
        if (slot == 1) {
            cancelBatch = true; FileSender transfer = sender;
            if (transfer != null) transfer.stop();
            else { Thread thread = sendThread; if (thread != null) thread.interrupt(); ui.clearTransfer(1); }
        } else {
            synchronized (admission) {
                PeerClient.CancelFlag preparation = downloadPreparation;
                if (preparation != null) preparation.cancel();
                MultiSourceDownloader transfer = downloader;
                if (transfer != null) transfer.stop();
                else if (preparation == null && receiver != null) receiver.cancelCurrentTransfer();
            }
        }
    }
    @Override public void onRefreshPeers() { ui.setPeers(broadcastReceiver.getPeers()); broadcastSender.sendNow(); }
    @Override public void onSendMessage(String display, String text) {
        Peer peer = peer(display);
        if (peer == null) { ui.addLog("Máy nhận tin không còn online."); return; }
        background.submit(() -> {
            try { PeerClient.sendMessage(peer, settings.peerName(), text); ui.addMessage("Tôi → " + peer.displayName(), text); }
            catch (IOException e) { ui.addLog("Không gửi được tin nhắn: " + e.getMessage()); }
        });
    }
    @Override public void onSettingsChanged(String name, int port, File folder) {
        background.submit(() -> {
            synchronized (admission) {
                FileReceiver replacement = null;
                try {
                    if (sending.get() || receiving.get()) throw new IOException("Hãy hoàn tất hoặc dừng truyền tải trước khi đổi cấu hình");
                    AppSettings next = new AppSettings(name, port, folder); next.validateDirectory();
                    if (port != settings.tcpPort()) { replacement = makeReceiver(next); replacement.start(); }
                    next.save(settingsFile);
                    if (replacement != null) { FileReceiver previous = receiver; receiver = replacement; previous.stop(); }
                    else receiver.setSaveDirectory(next.saveDirectory());
                    settings = next; broadcastReceiver.updateIdentity(name, port); broadcastSender.updateIdentity(name, port);
                    ui.setLocalSettings(name, port, next.saveDirectory(), BroadcastSender.localIp()); ui.addLog("Đã lưu và áp dụng cấu hình.");
                } catch (Exception e) {
                    if (replacement != null && replacement != receiver) replacement.stop();
                    ui.setLocalSettings(settings.peerName(), settings.tcpPort(), settings.saveDirectory(), BroadcastSender.localIp());
                    ui.addLog("Không đổi được cấu hình: " + e.getMessage());
                }
            }
        });
    }
    @Override public void close() {
        closed = true; cancelBatch = true;
        ui.setNetworkAvailable(false);
        if (downloadPreparation != null) downloadPreparation.cancel();
        broadcastSender.stop(); broadcastReceiver.stop();
        if (sender != null) sender.stop(); if (downloader != null) downloader.stop(); if (receiver != null) receiver.stop();
        outgoing.shutdownNow(); catalog.shutdownNow(); background.shutdownNow();
        try {
            outgoing.awaitTermination(3, TimeUnit.SECONDS); catalog.awaitTermination(3, TimeUnit.SECONDS);
            background.awaitTermination(3, TimeUnit.SECONDS); registry.close();
        } catch (IOException | InterruptedException e) { if (e instanceof InterruptedException) Thread.currentThread().interrupt(); }
    }
}
