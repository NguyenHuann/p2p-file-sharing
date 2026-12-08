package com.mycompany.p2pfilesharing;

import com.mycompany.p2pfilesharing.gui.*;
import com.mycompany.p2pfilesharing.model.*;
import com.mycompany.p2pfilesharing.network.tcp.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import java.awt.*;
import java.io.*;
import java.lang.reflect.*;
import java.net.*;
import java.nio.file.*;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import javax.swing.*;
import javax.swing.table.DefaultTableModel;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class GuiRegressionTest {
    @TempDir Path temp;
    MainFrameUI ui;
    @BeforeEach void create() throws Exception {
        Assumptions.assumeFalse(GraphicsEnvironment.isHeadless(), "Cần môi trường có màn hình cho kiểm thử Swing");
        SwingUtilities.invokeAndWait(() -> ui = new MainFrameUI());
    }
    @AfterEach void dispose() throws Exception { SwingUtilities.invokeAndWait(() -> { for (Window w : Window.getWindows()) w.dispose(); }); }
    static Object field(Object target, String name) throws Exception {
        Field f = target.getClass().getDeclaredField(name); f.setAccessible(true); return f.get(target);
    }
    void select(Path path) throws Exception {
        SwingUtilities.invokeAndWait(() -> {
            try {
                Method m = MainFrameUI.class.getDeclaredMethod("setPendingFiles", List.class); m.setAccessible(true); m.invoke(ui, List.of(path.toFile()));
            } catch (ReflectiveOperationException e) { throw new RuntimeException(e); }
        });
    }
    @Test void selectingFileNeverCreatesFakeTransferOrSuccess() throws Exception {
        Path source = Files.writeString(temp.resolve("selected.txt"), "Chưa gửi"); AtomicInteger sent = new AtomicInteger();
        ui.setListener(new MainFrameListener() { public void onSendRequested(List<File> f, String name, String ip, int port) { sent.incrementAndGet(); } });
        select(source);
        CountDownLatch elapsed = new CountDownLatch(1);
        SwingUtilities.invokeAndWait(() -> { javax.swing.Timer timer = new javax.swing.Timer(3500, e -> elapsed.countDown()); timer.setRepeats(false); timer.start(); });
        assertTrue(elapsed.await(5, TimeUnit.SECONDS));
        SwingUtilities.invokeAndWait(() -> {
            try {
                assertEquals(0, ((DefaultTableModel) field(ui, "historyModel")).getRowCount()); assertEquals(0, sent.get());
                assertEquals("0", ((JLabel) field(ui, "lblStatFilesValue")).getText());
                assertEquals(0, ((JPanel) field(ui, "pnlTransferItems")).getComponentCount());
            } catch (Exception e) { throw new RuntimeException(e); }
        });
    }
    @Test void hundredPercentRequiresVerifiedCompletionAndHistoryOnlyOnce() throws Exception {
        ui.beginTransfer(1, "file.bin", true, "receiver (127.0.0.1:9000)");
        ui.showTransfer(1, "file.bin", true, 100, "1 MB / 1 MB", "receiver");
        SwingUtilities.invokeAndWait(() -> {
            try { assertEquals(0, ((DefaultTableModel) field(ui, "historyModel")).getRowCount()); }
            catch (Exception e) { throw new RuntimeException(e); }
        });
        ui.completeTransfer(1, "file.bin"); ui.completeTransfer(1, "file.bin");
        SwingUtilities.invokeAndWait(() -> {
            try {
                DefaultTableModel history = (DefaultTableModel) field(ui, "historyModel");
                assertEquals(1, history.getRowCount()); assertEquals("Gửi", history.getValueAt(0, 2));
                assertEquals("receiver (127.0.0.1:9000)", history.getValueAt(0, 3));
                assertEquals("1", ((JLabel) field(ui, "lblStatFilesValue")).getText());
            } catch (Exception e) { throw new RuntimeException(e); }
        });
    }
    @Test void sameNamePeersKeepDistinctEndpointsInCombos() throws Exception {
        ui.addOrUpdatePeer("duplicate", "192.0.2.1", 9000, "now"); ui.addOrUpdatePeer("duplicate", "192.0.2.2", 9000, "now");
        SwingUtilities.invokeAndWait(() -> {
            try {
                assertEquals(2, ((JTable) field(ui, "tblPeers")).getRowCount());
                JComboBox<?> peers = (JComboBox<?>) field(ui, "cboSharePeer");
                assertEquals(2, peers.getItemCount()); assertNotEquals(peers.getItemAt(0), peers.getItemAt(1));
            } catch (Exception e) { throw new RuntimeException(e); }
        });
    }
    @Test void actualSearchSelectionPassesManifestAndEndpointToBackend() throws Exception {
        Path source = Files.writeString(temp.resolve("real.txt"), "real data");
        SharedFile file = new SharedFile(FileManifest.create(source.toFile()), new Peer("peer", "127.0.0.1", 9001));
        ui.addSearchResult(file); AtomicReference<SharedFile> selected = new AtomicReference<>();
        ui.setListener(new MainFrameListener() { public void onDownloadRequested(SharedFile result) { selected.set(result); } });
        SwingUtilities.invokeAndWait(() -> {
            for (Component component : all(ui)) {
                if (component instanceof JTable table && table.getColumnCount() == 4 && table.getColumnName(0).equals("Tên file")) table.setRowSelectionInterval(0, 0);
            }
            for (Component component : all(ui)) if (component instanceof JButton b && b.getText().equals("Tải file đã chọn")) b.doClick();
        });
        assertEquals(file, selected.get());
    }
    static List<Component> all(Container root) {
        List<Component> result = new java.util.ArrayList<>();
        for (Component component : root.getComponents()) { result.add(component); if (component instanceof Container container) result.addAll(all(container)); }
        return result;
    }
    @Test void settingsApplyToReceiverAndPersistAndOccupiedPortRollsBack() throws Exception {
        int port; try (ServerSocket probe = new ServerSocket(0)) { port = probe.getLocalPort(); }
        int udpPort; try (DatagramSocket probe = new DatagramSocket(0)) { udpPort = probe.getLocalPort(); }
        Path config = temp.resolve("settings.properties"); AppSettings initial = new AppSettings("initial", port, temp.resolve("old").toFile());
        try (AppController controller = new AppController(ui, initial, udpPort, config)) {
            controller.start();
            int newPort; try (ServerSocket probe = new ServerSocket(0)) { newPort = probe.getLocalPort(); }
            controller.onSettingsChanged("renamed", newPort, temp.resolve("new").toFile());
            TransferIntegrationTest.until(() -> {
                try { return Files.exists(config) && AppSettings.load(config).tcpPort() == newPort; }
                catch (IOException e) { return false; }
            });
            AppSettings saved = AppSettings.load(config); assertEquals("renamed", saved.peerName());
            // Nhận thật tại cổng/thư mục vừa áp dụng, không chỉ đổi nhãn giao diện.
            Path file = Files.writeString(temp.resolve("settings-receive.txt"), "new destination");
            TransferIntegrationTest.Sent sent = new TransferIntegrationTest.Sent();
            new FileSender("127.0.0.1", newPort, file.toFile(), "test", sent).run(); assertTrue(sent.complete, sent.error);
            assertEquals("new destination", Files.readString(temp.resolve("new/settings-receive.txt")));
            TransferIntegrationTest.until(() -> !((AtomicBoolean) get(controller, "receiving")).get());
            try (ServerSocket occupied = new ServerSocket(0)) {
                controller.onSettingsChanged("must-fail", occupied.getLocalPort(), temp.resolve("invalid-change").toFile());
                TransferIntegrationTest.until(() -> {
                    try { return ((JTextArea) field(ui, "txtLog")).getText().contains("Không đổi được cấu hình"); }
                    catch (Exception e) { return false; }
                });
                assertEquals(newPort, AppSettings.load(config).tcpPort());
                assertEquals("renamed", AppSettings.load(config).peerName());
            }
        }
    }
    static Object get(Object object, String name) {
        try { return field(object, name); } catch (Exception e) { throw new RuntimeException(e); }
    }
    @Test void cancellingWhileDiscoveringSourcesReleasesReceiveSlot() throws Exception {
        int port; try (ServerSocket probe = new ServerSocket(0)) { port = probe.getLocalPort(); }
        int udp; try (DatagramSocket probe = new DatagramSocket(0)) { udp = probe.getLocalPort(); }
        Path source = Files.writeString(temp.resolve("waiting.bin"), "file");
        CountDownLatch queried = new CountDownLatch(1), releaseServer = new CountDownLatch(1); AtomicReference<Socket> connection = new AtomicReference<>();
        try (ServerSocket slow = new ServerSocket(0);
             AppController controller = new AppController(ui, new AppSettings("self", port, temp.resolve("received").toFile()), udp, temp.resolve("settings.properties"))) {
            controller.start();
            Thread server = new Thread(() -> {
                try {
                    Socket socket = slow.accept(); connection.set(socket); DataInputStream in = new DataInputStream(socket.getInputStream());
                    assertEquals(FileReceiver.PROTOCOL_VERSION, in.readUTF()); assertEquals("SEARCH", in.readUTF()); in.readUTF();
                    queried.countDown(); releaseServer.await(10, TimeUnit.SECONDS);
                } catch (IOException | InterruptedException ignored) { }
            }); server.setDaemon(true); server.start();
            Object discovery = get(controller, "broadcastReceiver");
            Method process = discovery.getClass().getDeclaredMethod("processMessage", String.class, InetAddress.class); process.setAccessible(true);
            process.invoke(discovery, "PEER|slow|127.0.0.1|" + slow.getLocalPort(), InetAddress.getLoopbackAddress());
            SharedFile selected = new SharedFile(FileManifest.create(source.toFile()), new Peer("selected", "127.0.0.1", 19001));
            controller.onDownloadRequested(selected); assertTrue(queried.await(3, TimeUnit.SECONDS));
            assertTrue(((AtomicBoolean) get(controller, "receiving")).get()); assertNull(get(controller, "downloader")); controller.onStop(2);
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (((AtomicBoolean) get(controller, "receiving")).get() && System.nanoTime() < end) Thread.sleep(10);
            assertFalse(((AtomicBoolean) get(controller, "receiving")).get(), "Hủy khi tìm nguồn phải trả lại ô nhận ngay");
        } finally { releaseServer.countDown(); if (connection.get() != null) connection.get().close(); }
    }
}
