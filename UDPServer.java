package server;

import java.io.*;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.util.Arrays;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.zip.CRC32;

/**
 * A UDP file transfer server that handles multiple client requests concurrently.
 */
public class UDPServer {
    private static final int MAX_PACKET_SIZE = 65507;
    private static final int HEADER_SIZE = 13;
    private static final int MAX_DATA_SIZE = MAX_PACKET_SIZE - HEADER_SIZE;
    private static final int SOCKET_TIMEOUT = 5000;
    private static final int MAX_RETRIES = 5;
    private static Path currentDirectory;
    private static DatagramSocket serverSocket;
    private static final ExecutorService executor = Executors.newFixedThreadPool(10);
    private static volatile boolean running = true;

    /**
     * Main entry point for the UDP server.
     * Initializes server socket and starts listening for client requests.
     */
    public static void main(String[] args) {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 3000;
        currentDirectory = Paths.get(System.getProperty("user.dir"));

        try {
            serverSocket = new DatagramSocket(port);
            serverSocket.setSoTimeout(0); 
            System.out.printf("Server started on port %d%n", port);
            System.out.printf("Working directory: %s%n", currentDirectory);

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                System.out.println("\nShutting down server...");
                running = false;
                executor.shutdown();
                serverSocket.close();
            }));

            // Main server loop
            while (running) {
                try {
                    byte[] receiveData = new byte[MAX_PACKET_SIZE];
                    DatagramPacket receivePacket = new DatagramPacket(receiveData, receiveData.length);
                    serverSocket.receive(receivePacket);

                    // Handle client request in thread pool
                    executor.submit(() -> handleClientRequest(receivePacket));

                } catch (IOException e) {
                    if (running) {
                        System.out.println("Error receiving packet: " + e.getMessage());
                    }
                }
            }
        } catch (SocketException e) {
            System.out.println("Error creating server socket: " + e.getMessage());
        } finally {
            if (serverSocket != null && !serverSocket.isClosed()) {
                serverSocket.close();
            }
            executor.shutdown();
        }
    }

    /**
     * Handles incoming client requests by determining the request type and delegating to appropriate handler.
     */
    private static void handleClientRequest(DatagramPacket packet) {
        InetAddress clientAddress = packet.getAddress();
        int clientPort = packet.getPort();
        byte[] data = Arrays.copyOf(packet.getData(), packet.getLength());

        try {
            char requestType = (char) data[0];
            String payload = new String(data, 1, data.length - 1);

            switch (requestType) {
                case 'G':
                    handleGet(payload, clientAddress, clientPort);
                    break;
                case 'P':
                    handlePut(payload, clientAddress, clientPort);
                    break;
                case 'C':
                    handleCD(payload, clientAddress, clientPort);
                    break;
                case 'A':
                case 'N':
                    // Handle ACK/NAK in respective upload/download handlers
                    break;
                default:
                    sendError(clientAddress, clientPort, "Unknown request type: " + requestType);
            }
        } catch (Exception e) {
            System.out.printf("Error handling request from %s:%d - %s%n",
                    clientAddress.getHostAddress(), clientPort, e.getMessage());
            try {
                sendError(clientAddress, clientPort, "Internal server error: " + e.getMessage());
            } catch (IOException ex) {
                System.out.println("Error sending error response: " + ex.getMessage());
            }
        }
    }

    /**
     * Handles the change directory (CD) command from client.
     */
    private static void handleCD(String path, InetAddress clientAddress, int clientPort)
            throws IOException {
        Path newPath = currentDirectory.resolve(path).normalize();

        // Check if path exists and is a directory
        if (!Files.exists(newPath)) {
            sendError(clientAddress, clientPort, "Directory does not exist: " + path);
            return;
        }

        if (!Files.isDirectory(newPath)) {
            sendError(clientAddress, clientPort, "Not a directory: " + path);
            return;
        }

        // Update current directory and send confirmation
        currentDirectory = newPath;
        String message = "Changed directory to: " + currentDirectory;
        ByteBuffer buffer = ByteBuffer.allocate(message.length() + 1);
        buffer.put((byte) 'S');
        buffer.put(message.getBytes());

        DatagramPacket response = new DatagramPacket(
                buffer.array(),
                buffer.position(),
                clientAddress,
                clientPort
        );
        serverSocket.send(response);

        System.out.printf("Client %s:%d changed directory to: %s%n",
                clientAddress.getHostAddress(), clientPort, currentDirectory);
    }

    /**
     * Sends an error message to the client.
     */
    private static void sendError(InetAddress clientAddress, int clientPort, String message)
            throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(message.length() + 1);
        buffer.put((byte) 'X');
        buffer.put(message.getBytes());
        DatagramPacket errorPacket = new DatagramPacket(
                buffer.array(),
                buffer.position(),
                clientAddress,
                clientPort
        );
        serverSocket.send(errorPacket);
    }
    /**
     * Handles GET request to send file to client.
     */
    private static void handleGet(String fileName, InetAddress clientAddress, int clientPort)
            throws IOException {
        Path filePath = currentDirectory.resolve(fileName).normalize();

        // Security check - prevent directory traversal
        if (!filePath.startsWith(currentDirectory)) {
            sendError(clientAddress, clientPort, "Access denied - invalid path");
            return;
        }

        if (!Files.exists(filePath)) {
            sendError(clientAddress, clientPort, "File not found: " + fileName);
            return;
        }

        if (!Files.isRegularFile(filePath)) {
            sendError(clientAddress, clientPort, "Not a regular file: " + fileName);
            return;
        }

        System.out.printf("Client %s:%d requested file: %s%n",
                clientAddress.getHostAddress(), clientPort, fileName);

        // Send file size first
        long fileSize = Files.size(filePath);
        ByteBuffer sizeBuffer = ByteBuffer.allocate(8);
        sizeBuffer.putLong(fileSize);
        if (!sendWithAck(clientAddress, clientPort, 'S', 0, sizeBuffer.array())) {
            System.out.println("Failed to send file size information");
            return;
        }

        try (FileInputStream fis = new FileInputStream(filePath.toFile())) {
            byte[] buffer = new byte[MAX_DATA_SIZE];
            int bytesRead;
            int sequence = 0;
            long totalBytes = 0;

            while ((bytesRead = fis.read(buffer)) != -1) {
                byte[] chunk = Arrays.copyOf(buffer, bytesRead);
                if (!sendWithAck(clientAddress, clientPort, 'D', sequence, chunk)) {
                    System.out.println("Failed to send file chunk");
                    return;
                }
                totalBytes += bytesRead;
                sequence++;

                if (sequence % 100 == 0) {
                    System.out.printf("\rProgress: %.1f%% (%.3f MB / %.3f MB)",
                            (totalBytes * 100.0) / fileSize,
                            totalBytes / (1024.0 * 1024.0),
                            fileSize / (1024.0 * 1024.0));
                }
            }

            // Send end marker
            if (!sendWithAck(clientAddress, clientPort, 'E', sequence, new byte[0])) {
                System.out.println("Failed to send end marker");
                return;
            }

            System.out.printf("\nFile sent successfully: %s (%.3f MB)%n",
                    fileName, totalBytes / (1024.0 * 1024.0));
        }
    }

    /**
     * Handles PUT request to receive file from client.
     */
    private static void handlePut(String fileName, InetAddress clientAddress, int clientPort)
            throws IOException {
        Path filePath = currentDirectory.resolve(fileName).normalize();

        // Security check - prevent directory traversal
        if (!filePath.startsWith(currentDirectory)) {
            sendError(clientAddress, clientPort, "Access denied - invalid path");
            return;
        }

        System.out.printf("Client %s:%d is uploading file: %s%n",
                clientAddress.getHostAddress(), clientPort, fileName);

        // Send ready signal
        ByteBuffer buffer = ByteBuffer.allocate(1);
        buffer.put((byte) 'R');
        DatagramPacket readyPacket = new DatagramPacket(
                buffer.array(),
                buffer.position(),
                clientAddress,
                clientPort
        );
        serverSocket.send(readyPacket);

        Path tempFile = filePath.resolveSibling(fileName + ".tmp");
        try (FileOutputStream fos = new FileOutputStream(tempFile.toFile())) {
            int expectedSequence = 0;
            long totalBytes = 0;

            while (true) {
                try {
                    DatagramPacket packet = receivePacketWithTimeout(SOCKET_TIMEOUT);

                    if (!packet.getAddress().equals(clientAddress) ||
                            packet.getPort() != clientPort) {
                        continue;
                    }

                    byte[] packetData = Arrays.copyOf(packet.getData(), packet.getLength());
                    ByteBuffer packetBuffer = ByteBuffer.wrap(packetData);

                    char type = (char) packetBuffer.get();
                    int sequence = packetBuffer.getInt();
                    long checksum = packetBuffer.getLong();
                    byte[] data = new byte[packetData.length - HEADER_SIZE];
                    packetBuffer.get(data);

                    // Verify checksum
                    CRC32 crc = new CRC32();
                    crc.update(data);
                    if (crc.getValue() != checksum) {
                        sendNak(clientAddress, clientPort, sequence);
                        continue;
                    }

                    // Handle packet based on type
                    if (type == 'E') {
                        sendAck(clientAddress, clientPort, sequence);
                        break;
                    }

                    if (sequence == expectedSequence) {
                        fos.write(data);
                        totalBytes += data.length;
                        expectedSequence++;
                        sendAck(clientAddress, clientPort, sequence);

                        if (expectedSequence % 100 == 0) {
                            System.out.printf("\rReceived: %.3f MB",
                                    totalBytes / (1024.0 * 1024.0));
                        }
                    } else {
                        sendNak(clientAddress, clientPort, expectedSequence);
                    }

                } catch (SocketTimeoutException e) {
                    throw new IOException("Transfer timed out");
                }
            }

            Files.move(tempFile, filePath, StandardCopyOption.REPLACE_EXISTING);
            System.out.printf("\nFile received successfully: %s (%.3f MB)%n",
                    fileName, totalBytes / (1024.0 * 1024.0));

        } catch (IOException e) {
            Files.deleteIfExists(tempFile);
            throw e;
        }
    }

    /**
     * Sends data packet with retries and waits for acknowledgment.
     */
    private static boolean sendWithAck(InetAddress clientAddress, int clientPort,
                                       char type, int sequence, byte[] data) throws IOException {
        int retries = 0;

        while (retries < MAX_RETRIES) {
            try {
                CRC32 crc = new CRC32();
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
                        clientAddress,
                        clientPort);
                serverSocket.send(packet);

                DatagramPacket response = receivePacketWithTimeout(SOCKET_TIMEOUT);

                if (!response.getAddress().equals(clientAddress) ||
                        response.getPort() != clientPort) {
                    continue;
                }

                ByteBuffer responseBuffer = ByteBuffer.wrap(
                        Arrays.copyOf(response.getData(), response.getLength()));
                char responseType = (char) responseBuffer.get();
                int responseSequence = responseBuffer.getInt();

                if (responseType == 'A' && responseSequence == sequence) {
                    return true;
                } else if (responseType == 'N' && responseSequence == sequence) {
                    retries++;
                }
            } catch (SocketTimeoutException e) {
                retries++;
            }
        }

        return false;
    }

    /**
     * Sends acknowledgment packet.
     */
    private static void sendAck(InetAddress clientAddress, int clientPort, int sequence)
            throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(5);
        buffer.put((byte) 'A');
        buffer.putInt(sequence);
        DatagramPacket ackPacket = new DatagramPacket(
                buffer.array(),
                buffer.position(),
                clientAddress,
                clientPort
        );
        serverSocket.send(ackPacket);
    }

    /**
     * Sends negative acknowledgment packet.
     */
    private static void sendNak(InetAddress clientAddress, int clientPort, int sequence)
            throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(5);
        buffer.put((byte) 'N');
        buffer.putInt(sequence);
        DatagramPacket nakPacket = new DatagramPacket(
                buffer.array(),
                buffer.position(),
                clientAddress,
                clientPort
        );
        serverSocket.send(nakPacket);
    }

    /**
     * Receives a packet with timeout.
     */
    private static DatagramPacket receivePacketWithTimeout(int timeout) throws IOException {
        serverSocket.setSoTimeout(timeout);
        byte[] buffer = new byte[MAX_PACKET_SIZE];
        DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
        serverSocket.receive(packet);
        return packet;
    }
}
