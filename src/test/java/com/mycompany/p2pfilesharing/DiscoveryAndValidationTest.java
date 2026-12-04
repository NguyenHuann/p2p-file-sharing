package com.mycompany.p2pfilesharing;

import com.mycompany.p2pfilesharing.model.*;
import com.mycompany.p2pfilesharing.network.udp.BroadcastReceiver;
import com.mycompany.p2pfilesharing.utils.ZipUtils;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.zip.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class DiscoveryAndValidationTest {
    @TempDir Path temp;
    @Test void discoversDuplicateNamesByEndpointAndExpiresAfterFifteenSeconds() throws Exception {
        int port; try (DatagramSocket probe = new DatagramSocket(0)) { port = probe.getLocalPort(); }
        BroadcastReceiver receiver = new BroadcastReceiver("self", 9000, port);
        CountDownLatch found = new CountDownLatch(1), expired = new CountDownLatch(1); AtomicBoolean seen = new AtomicBoolean();
        receiver.setOnPeerListChanged(peers -> { if (peers.size() == 2) { seen.set(true); found.countDown(); } if (seen.get() && peers.isEmpty()) expired.countDown(); });
        receiver.start();
        try {
            TransferIntegrationTest.until(() -> {
                try { return GuiRegressionTest.field(receiver, "socket") instanceof DatagramSocket s && s.isBound(); }
                catch (Exception e) { return false; }
            });
            try (DatagramSocket sender = new DatagramSocket()) {
                for (String message : List.of("INVALID", "PEER|bad|127.0.0.1|999999", "PEER|duplicate|192.0.2.1|19001", "PEER|duplicate|192.0.2.1|19002")) {
                    byte[] bytes = message.getBytes(StandardCharsets.UTF_8);
                    sender.send(new DatagramPacket(bytes, bytes.length, InetAddress.getLoopbackAddress(), port));
                }
            }
            assertTrue(found.await(3, TimeUnit.SECONDS));
            assertTrue(receiver.getPeers().stream().allMatch(peer -> peer.getIpAddress().equals("127.0.0.1")));
            assertTrue(expired.await(18, TimeUnit.SECONDS)); assertTrue(receiver.getPeers().isEmpty());
        } finally { receiver.stop(); }
    }
    @Test void peerParsesSpecifiedBroadcastFormat() {
        Peer peer = new Peer("PEER|MyPC|192.168.1.5|9000");
        assertEquals("MyPC", peer.getPeerName()); assertEquals("192.168.1.5:9000", peer.key()); assertTrue(peer.isOnline());
        assertTrue(peer.getSharedFiles().isEmpty()); assertThrows(IllegalArgumentException.class, () -> new Peer("WRONG|x|ip|9000"));
    }
    @Test void identityChangeIgnoresOldLocalBroadcastButKeepsAnotherLocalPeer() throws Exception {
        BroadcastReceiver receiver = new BroadcastReceiver("self", 9000, 8888);
        var process = BroadcastReceiver.class.getDeclaredMethod("processMessage", String.class, InetAddress.class); process.setAccessible(true);
        receiver.updateIdentity("renamed", 9001);
        process.invoke(receiver, "PEER|self|127.0.0.1|9000", InetAddress.getLoopbackAddress());
        process.invoke(receiver, "PEER|another|127.0.0.1|9002", InetAddress.getLoopbackAddress());
        assertEquals(1, receiver.getPeers().size()); assertEquals(9002, receiver.getPeers().get(0).getTcpPort());
    }
    @Test void configurationRejectsBadNamesAndPersists() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> new AppSettings("bad|name", 9000, temp.toFile()));
        assertThrows(IllegalArgumentException.class, () -> new AppSettings("ok", -1, temp.toFile()));
        AppSettings settings = new AppSettings("Máy của tôi", 9012, temp.resolve("received").toFile()); settings.validateDirectory();
        Path config = temp.resolve("config/settings.properties"); settings.save(config);
        assertEquals(settings, AppSettings.load(config));
    }
    @Test void rejectsTraversalAndUntrustedSizeMetadata() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> new FileManifest("../escape.bin", 0, "a".repeat(40), 65536, List.of(), ""));
        assertThrows(IllegalArgumentException.class, () -> new FileManifest("file.bin", -1, "a".repeat(40), 65536, List.of(), ""));
        assertThrows(IllegalArgumentException.class, () -> new FileManifest("file.bin", 0, "", 65536, List.of(), ""));
        Path zip = temp.resolve("malicious.zip");
        try (ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(zip))) { out.putNextEntry(new ZipEntry("../escape.txt")); out.write(1); out.closeEntry(); }
        assertThrows(IOException.class, () -> ZipUtils.unzip(zip.toFile(), temp.resolve("extracted").toFile()));
        assertFalse(Files.exists(temp.resolve("escape.txt")));
    }
}
