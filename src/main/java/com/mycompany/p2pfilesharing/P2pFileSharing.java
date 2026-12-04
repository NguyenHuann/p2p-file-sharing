package com.mycompany.p2pfilesharing;

import com.mycompany.p2pfilesharing.gui.MainFrameUI;
import com.mycompany.p2pfilesharing.model.AppSettings;
import java.nio.file.*;
import javax.swing.*;

public class P2pFileSharing {
    public static void main(String[] args) {
        System.setProperty("awt.useSystemAAFontSettings", "on"); System.setProperty("swing.aatext", "true");
        Path config = Path.of(System.getProperty("p2p.config", Path.of(System.getProperty("user.home"), ".p2p-share", "settings.properties").toString()));
        SwingUtilities.invokeLater(() -> {
            MainFrameUI ui = new MainFrameUI(); ui.setVisible(true);
            new Thread(() -> {
                AppController controller = null;
                try {
                    AppSettings saved = AppSettings.load(config);
                    AppSettings settings = new AppSettings(args.length > 0 ? args[0] : saved.peerName(),
                            args.length > 1 ? Integer.parseInt(args[1]) : saved.tcpPort(), saved.saveDirectory());
                    int udpPort = args.length > 2 ? Integer.parseInt(args[2]) : 8888;
                    controller = new AppController(ui, settings, udpPort, config); controller.start();
                    AppController active = controller;
                    Runtime.getRuntime().addShutdownHook(new Thread(active::close, "P2P-Shutdown"));
                } catch (Exception e) {
                    if (controller != null) controller.close();
                    ui.setNetworkAvailable(false);
                    ui.addLog("Không khởi động được dịch vụ: " + e.getMessage());
                }
            }, "P2P-Startup").start();
        });
    }
}
