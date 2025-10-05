package org.example.demorabbitmq;

import com.rabbitmq.client.*;

import java.nio.charset.StandardCharsets;
import java.util.Scanner;
import java.util.UUID;

import static org.example.demorabbitmq.RabbitConfig.*;

public class AdminReceiver {

    public static void main(String[] args) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(HOST);
        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        channel.exchangeDeclare(EXCHANGE_TO_ADMIN, "fanout");
        channel.exchangeDeclare(EXCHANGE_TO_STUDENT, "direct");

        // Mỗi admin có queue riêng (auto delete)
        String adminQueue = channel.queueDeclare().getQueue();
        channel.queueBind(adminQueue, EXCHANGE_TO_ADMIN, "");

        UUID uid = UUID.randomUUID();

        System.out.println("[*] Quản trị viên " + uid +" đang lắng nghe tin nhắn sinh viên...");
        System.out.println("Gõ: studentId|nội dung để trả lời");

        // Thread nhận tin
        new Thread(() -> {
            DeliverCallback callback = (consumerTag, delivery) -> {
                String msg = new String(delivery.getBody(), StandardCharsets.UTF_8);
                String[] parts = msg.split("\\|", 2);
                String studentId = parts[0];
                String content = parts.length > 1 ? parts[1] : "";
                System.out.println("\n📩 [" + studentId + "]: " + content);
                System.out.print("> ");
            };
            try {
                channel.basicConsume(adminQueue, true, callback, consumerTag -> {});
            } catch (Exception e) {
                e.printStackTrace();
            }
        }).start();

        // Thread gửi phản hồi
        Scanner scanner = new Scanner(System.in);
        while (true) {
            System.out.print("> ");
            String input = scanner.nextLine();
            if (input.equalsIgnoreCase("exit")) break;

            String[] parts = input.split("\\|", 2);
            if (parts.length < 2) {
                System.out.println("❌ Sai định dạng! Dùng: studentId|nội dung");
                continue;
            }
            String studentId = parts[0];
            String reply = parts[1];
            channel.basicPublish(EXCHANGE_TO_STUDENT, studentId, null, reply.getBytes(StandardCharsets.UTF_8));
            System.out.println("✅ Đã gửi phản hồi đến " + studentId);
        }

        channel.close();
        connection.close();
    }
}
