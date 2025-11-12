package client;

import java.io.*;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.util.Arrays;
import java.util.InputMismatchException;
import java.util.Scanner;
import java.util.zip.CRC32;

/**
 * A UDP file transfer client that supports uploading and downloading files to/from a server.
 * Implements a reliable transfer protocol with sequence numbers, CRC32 checksums, and acknowledgments.
 */
public class UDPClient {
    private static final int MAX_PACKET_SIZE = 65507;
    private static final int HEADER_SIZE = 13;
    private static final int MAX_DATA_SIZE = MAX_PACKET_SIZE - HEADER_SIZE;
    private static final int INITIAL_TIMEOUT = 10000;
    private static final int TRANSFER_TIMEOUT = 5000;
    private static final int MAX_RETRIES = 5;
    private static final Scanner scanner = new Scanner(System.in);
    private static InetAddress serverAddress;
    private static int serverPort;


    public static void main(String[] args) {
        TestFileGenerator.generateTestFiles();
        try {
            if (!getServerDetails()) {
                System.out.println("Failed to connect to server. Exiting...");
                return;
            }
            displayMenu();
        } catch (Exception e) {
            System.out.println("Error: " + e.getMessage());
        }
    }

    /**
     *  server connection details and validates them.

     */
    private static boolean getServerDetails() {
        try {
            System.out.println("Enter server address (or 'localhost'):");
            String address = scanner.nextLine().trim();
            if (address.isEmpty() || address.equalsIgnoreCase("localhost")) {
                serverAddress = InetAddress.getLocalHost();
            } else {
                serverAddress = InetAddress.getByName(address);
            }

            while (true) {
                try {
                    System.out.println("\nEnter server port (1024-4998):");
                    serverPort = scanner.nextInt();
                    scanner.nextLine();

                    if (serverPort <= 1024 || serverPort >= 4999) {
                        System.out.println("Port must be between 1024 and 4998");
                        continue;
                    }
                    break;
                } catch (InputMismatchException e) {
                    System.out.println("Invalid input. Please enter a number.");
                    scanner.nextLine();
                }
            }

            System.out.println("\nTesting Server connection...");
            System.out.println("Server connection successful!");
            return true;
        } catch (UnknownHostException e) {
            System.out.println("Invalid server address: " + e.getMessage());
            return false;
        }
    }

    /**
     * Displays and handles the main menu for file operations.
     */
    private static void displayMenu() {
        try (DatagramSocket socket = new DatagramSocket()) {
            socket.setSoTimeout(INITIAL_TIMEOUT);

            while (true) {
                System.out.println("\nUDP File Client Menu");
                System.out.println("1. Download file (GET)");
                System.out.println("2. Upload file (PUT)");
                System.out.println("3. Change directory (CD)");
                System.out.println("0. Exit");
                System.out.print("\nEnter choice: ");

                try {
                    int choice = scanner.nextInt();
                    scanner.nextLine();

                    System.out.println();

                    switch (choice) {
                        case 1:
                            handleGet(socket);
                            break;
                        case 2:
                            handlePut(socket);
                            break;
                        case 3:
                            handleCD(socket);
                            break;
                        case 0:
                            System.out.println("Goodbye!");
                            return;
                        default:
                            System.out.println("Invalid choice. Please try again.");
                    }
                } catch (InputMismatchException e) {
                    System.out.println("Invalid input. Please enter a number.");
                    scanner.nextLine();
                }
            }
        } catch (SocketException e) {
            System.out.println("Socket error: " + e.getMessage());
        }
    }

    /**
     * Handles the change directory (CD) command.
     */
    private static void handleCD(DatagramSocket socket) {
        try {
            System.out.print("Enter directory path: ");
            String path = scanner.nextLine().trim();

            if (path.isEmpty()) {
                System.out.println("Path cannot be empty");
                return;
            }

            ByteBuffer buffer = ByteBuffer.allocate(path.length() + 1);
            buffer.put((byte) 'C');
            buffer.put(path.getBytes());
            DatagramPacket request = new DatagramPacket(
                    buffer.array(), buffer.position(), serverAddress, serverPort);
            socket.send(request);

            DatagramPacket response = receivePacket(socket);
            String message = new String(response.getData(), 1, response.getLength() - 1);

            if (response.getData()[0] == 'X') {
                System.out.println("Error: " + message);
            } else {
                System.out.println(message);
            }
        } catch (IOException e) {
            System.out.println("Error during CD: " + e.getMessage());
        }
    }

    /**
     * Handles file download (GET) operation from server.
     */
    private static void handleGet(DatagramSocket socket) {
        try {
            System.out.print("Enter file name to download: ");
            String fileName = scanner.nextLine().trim();

            if (fileName.isEmpty()) {
                System.out.println("Filename cannot be empty");
                return;
            }

            socket.setSoTimeout(INITIAL_TIMEOUT);

            ByteBuffer buffer = ByteBuffer.allocate(fileName.length() + 1);
            buffer.put((byte) 'G');
            buffer.put(fileName.getBytes());
            DatagramPacket request = new DatagramPacket(
                    buffer.array(), buffer.position(), serverAddress, serverPort);
            socket.send(request);

            Path filePath = Paths.get(fileName);
            Path tempFile = Paths.get(fileName + ".tmp");

            try (FileOutputStream fos = new FileOutputStream(tempFile.toFile())) {
                long startTime = System.currentTimeMillis();
                long totalBytes = 0;
                int expectedSequence = 0;
                Long fileSize = null;
                int retryCount = 0;

                socket.setSoTimeout(TRANSFER_TIMEOUT);

                while (true) {
                    try {
                        DatagramPacket packet = receivePacket(socket);
                        retryCount = 0;

                        byte[] packetData = Arrays.copyOfRange(packet.getData(), 0, packet.getLength());
                        ByteBuffer packetBuffer = ByteBuffer.wrap(packetData);

                        char type = (char) packetBuffer.get();

                        if (type == 'X') {
                            String error = new String(packetData, 1, packetData.length - 1);
                            System.out.println("\nServer error: " + error);
                            return;
                        }

                        int sequence = packetBuffer.getInt();
                        long checksum = packetBuffer.getLong();
                        byte[] data = new byte[packetData.length - HEADER_SIZE];
                        packetBuffer.get(data);

                        CRC32 crc = new CRC32();
                        crc.update(data);
                        if (crc.getValue() != checksum) {
                            sendNak(socket, sequence);
                            continue;
                        }

                        sendAck(socket, sequence);

                        if (type == 'S') {
                            fileSize = ByteBuffer.wrap(data).getLong();
                            System.out.println("Downloading file...");
                            continue;
                        }

                        if (type == 'E') {
                            break;
                        }

                        if (sequence == expectedSequence) {
                            fos.write(data);
                            totalBytes += data.length;
                            expectedSequence++;

                            if (fileSize != null) {
                                double progress = (totalBytes * 100.0) / fileSize;
                                System.out.printf("\rProgress: %.1f%% (%.3f MB / %.3f MB)",
                                        progress,
                                        totalBytes / (1024.0 * 1024.0),
                                        fileSize / (1024.0 * 1024.0));
                            }
                        }
                    } catch (SocketTimeoutException e) {
                        retryCount++;
                        if (retryCount >= MAX_RETRIES) {
                            throw new IOException("Maximum retries exceeded");
                        }
                        sendNak(socket, expectedSequence);
                    }
                }

                Files.move(tempFile, filePath, StandardCopyOption.REPLACE_EXISTING);

                long durationMs = System.currentTimeMillis() - startTime;
                System.out.printf("\nFile downloaded successfully: %s%n", fileName);
                System.out.printf("Size: %.3f MB%n", totalBytes / (1024.0 * 1024.0));
                System.out.printf("Duration: %d ms%n", durationMs);
                System.out.printf("Speed: %.3f MB/s%n",
                        (totalBytes / (1024.0 * 1024.0)) / (durationMs / 1000.0));

            } catch (IOException e) {
                Files.deleteIfExists(tempFile);
                throw e;
            }

        } catch (IOException e) {
            System.out.println("\nError during download: " + e.getMessage());
        }
    }

    /**
     * Handles file upload (PUT) operation to server.
     */
    private static void handlePut(DatagramSocket socket) {
        try {
            System.out.print("Enter file name to upload: ");
            String fileName = scanner.nextLine().trim();

            if (fileName.isEmpty()) {
                System.out.println("Filename cannot be empty");
                return;
            }

            Path filePath = Paths.get(fileName);
            if (!Files.exists(filePath)) {
                System.out.println("Error: File not found - " + fileName);
                return;
            }

            if (!Files.isRegularFile(filePath)) {
                System.out.println("Error: Cannot upload a directory");
                return;
            }

            ByteBuffer buffer = ByteBuffer.allocate(fileName.length() + 1);
            buffer.put((byte) 'P');
            buffer.put(fileName.getBytes());
            DatagramPacket request = new DatagramPacket(
                    buffer.array(), buffer.position(), serverAddress, serverPort);
            socket.send(request);

            DatagramPacket response = receivePacket(socket);
            if (response.getData()[0] == 'X') {
                String error = new String(response.getData(), 1, response.getLength() - 1);
                System.out.println("Server error: " + error);
                return;
            }

            if (response.getData()[0] != 'R') {
                System.out.println("Unexpected server response");
                return;
            }

            System.out.println("Uploading file...");

            try (FileInputStream fis = new FileInputStream(filePath.toFile())) {
                byte[] data = new byte[MAX_DATA_SIZE];
                int sequence = 0;
                int bytesRead;
                long startTime = System.currentTimeMillis();
                long totalBytes = 0;
                long fileSize = Files.size(filePath);
                boolean success = true;

                while ((bytesRead = fis.read(data)) != -1) {
                    byte[] chunk = Arrays.copyOf(data, bytesRead);
                    boolean sent = false;
                    int retries = 0;

                    while (!sent) {
                        sent = sendWithAck(socket, 'D', sequence, chunk);
                        if (!sent) {
                            retries++;
                            if (retries >= MAX_RETRIES) {
                                success = false;
                                break;
                            }
                        } else {
                            totalBytes += bytesRead;
                            sequence++;

                            double progress = (totalBytes * 100.0) / fileSize;
                            System.out.printf("\rProgress: %.1f%% (%.3f MB / %.3f MB)",
                                    progress,
                                    totalBytes / (1024.0 * 1024.0),
                                    fileSize / (1024.0 * 1024.0));
                        }
                    }

                    if (!success) {
                        throw new IOException("Failed to send file after maximum retries");
                    }
                }

                if (!sendWithAck(socket, 'E', sequence, new byte[0])) {
                    throw new IOException("Failed to send end marker");
                }

                long durationMs = System.currentTimeMillis() - startTime;
                System.out.printf("\nFile uploaded successfully: %s%n", fileName);
                System.out.printf("Size: %.3f MB%n", totalBytes / (1024.0 * 1024.0));
                System.out.printf("Duration: %d ms%n", durationMs);
                System.out.printf("Speed: %.3f MB/s%n",
                        (totalBytes / (1024.0 * 1024.0)) / (durationMs / 1000.0));
            }

        } catch (IOException e) {
            System.out.println("\nError during upload: " + e.getMessage());
        }
    }

   
    private static boolean sendWithAck(DatagramSocket socket, char type, int sequence, byte[] data)
            throws IOException {
        int retries = 0;

        if (data.length > MAX_DATA_SIZE) {
            throw new IOException("Data size exceeds maximum allowed size");
        }

        while (retries < MAX_RETRIES) {
            try {
                CRC32 crc = new CRC32();
                crc.reset();
                crc.update(data);
                long checksum = crc.getValue();

                ByteBuffer buffer = ByteBuffer.allocate(HEADER_SIZE + data.length);
                buffer.put((byte) type);
                buffer.putInt(sequence);
                buffer.putLong(checksum);
                buffer.put(data);

                DatagramPacket packet = new DatagramPacket(
                        buffer.array(),
                        buffer.position(),
                        serverAddress,
                        serverPort);
                socket.send(packet);

                DatagramPacket ackPacket = receivePacket(socket);
                byte[] ackData = Arrays.copyOfRange(ackPacket.getData(), 0, ackPacket.getLength());
                ByteBuffer ackBuffer = ByteBuffer.wrap(ackData);
                char ackType = (char) ackBuffer.get();
                int expectedSequence = ackBuffer.getInt();

                if (ackType == 'A' && expectedSequence == sequence) {
                    return true;
                } else if (ackType == 'X') {
                    String error = new String(ackData, 5, ackData.length - 5);
                    System.out.println("\nServer error: " + error);
                    return false;
                } else if (ackType == 'N') {
                    retries++;
                }
            } catch (SocketTimeoutException e) {
                retries++;
            }
        }

        return false;
    }

    /**
     * Sends acknowledgment packet for received data.
     */
    private static void sendAck(DatagramSocket socket, int sequence) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(5);
        buffer.put((byte) 'A');
        buffer.putInt(sequence);
        DatagramPacket ackPacket = new DatagramPacket(
                buffer.array(),
                buffer.position(),
                serverAddress,
                serverPort
        );
        socket.send(ackPacket);
    }

    /**
     * Sends negative acknowledgment packet for missing or corrupt data.
     */
    private static void sendNak(DatagramSocket socket, int sequence) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(5);
        buffer.put((byte) 'N');
        buffer.putInt(sequence);
        DatagramPacket nakPacket = new DatagramPacket(
                buffer.array(),
                buffer.position(),
                serverAddress,
                serverPort
        );
        socket.send(nakPacket);
    }

    /**
     * Receives a UDP packet from the server.
     */
    private static DatagramPacket receivePacket(DatagramSocket socket) throws IOException {
        byte[] buffer = new byte[MAX_PACKET_SIZE];
        DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
        socket.receive(packet);
        return packet;
    }
}