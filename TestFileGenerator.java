
package client;

import java.io.IOException;
import java.nio.file.*;

public class TestFileGenerator {
    private static final long MB = 1024 * 1024;

    public static void generateTestFiles() {
        long[] sizesInMB = {1, 25, 50, 100};

        for (long size : sizesInMB) {
            Path filePath = Paths.get("test_" + size + "MB.txt");
            try {
                if (!Files.exists(filePath)) {
                    Files.write(filePath, new byte[(int)(size * MB)]);
                }
            } catch (IOException e) {
                System.out.println("Failed to generate test file: " + filePath);
            }
        }
    }
}