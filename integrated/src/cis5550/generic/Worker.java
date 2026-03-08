package cis5550.generic;

import cis5550.tools.Logger;
import cis5550.tools.HTTP;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

public class Worker {

    private static final Logger logger = Logger.getLogger(Worker.class);

    protected static List<String> workers = new CopyOnWriteArrayList<>();

    public static void startPingThread(String coordinatorIP, int coordinatorPort, String id, int portNumber) {
        (new Thread(() -> {
//            logger.info(" Ping thread started");
            while(true) {
                try {
                    // Build the URL for the /ping request
                    String pingUrl = "http://" + coordinatorIP + ":" + coordinatorPort + "/ping?id=" + id + "&port=" + portNumber;
                    HTTP.doRequest("GET", pingUrl, null);

//                    logger.info(" Sent ping request with: " + url);

                    Thread.sleep(5000);
                } catch (Exception e) {
                    logger.info(" Error: " + e);
                }
            }

        })).start();
    }

}
