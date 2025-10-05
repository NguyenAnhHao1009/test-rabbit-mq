package org.example.demorabbitmq;

import com.rabbitmq.client.*;
import javafx.application.Application;
import javafx.application.Platform;
import javafx.geometry.Insets;
import javafx.scene.Scene;
import javafx.scene.control.*;
import javafx.scene.layout.VBox;
import javafx.stage.Stage;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

public class StudentApplication extends Application {

    private String studentId;
    private String replyQueueName;
    private Channel channel;
    private TextArea chatArea;
    private TextField inputField;

    @Override
    public void start(Stage stage) throws Exception {
        studentId = "student-" + UUID.randomUUID().toString().substring(0, 5);

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(RabbitConfig.HOST);
        Connection connection = factory.newConnection();
        channel = connection.createChannel();

        // 1️⃣ Exchange sinh viên gửi tin
        channel.exchangeDeclare(RabbitConfig.EXCHANGE_TO_ADMIN, "fanout");

        // 2️⃣ Exchange quản trị gửi phản hồi
        channel.exchangeDeclare(RabbitConfig.EXCHANGE_TO_STUDENT, "direct");

        // 3️⃣ Queue riêng cho sinh viên để nhận phản hồi
        replyQueueName = "queue_" + studentId;
        channel.queueDeclare(replyQueueName, false, false, true, null);
        channel.queueBind(replyQueueName, RabbitConfig.EXCHANGE_TO_STUDENT, studentId);

        // 4️⃣ UI
        chatArea = new TextArea();
        chatArea.setEditable(false);
        inputField = new TextField();
        inputField.setPromptText("Nhập tin nhắn...");
        Button sendBtn = new Button("Gửi");

        sendBtn.setOnAction(e -> sendMessage());

        VBox root = new VBox(10, chatArea, inputField, sendBtn);
        root.setPadding(new Insets(10));
        stage.setScene(new Scene(root, 400, 300));
        stage.setTitle("Sinh viên chat (" + studentId + ")");
        stage.show();

        // 5️⃣ Nhận phản hồi từ admin
        DeliverCallback callback = (consumerTag, delivery) -> {
            String message = new String(delivery.getBody(), StandardCharsets.UTF_8);
            Platform.runLater(() -> chatArea.appendText("[Admin]: " + message + "\n"));
        };
        channel.basicConsume(replyQueueName, true, callback, consumerTag -> {});
    }

    private void sendMessage() {
        try {
            String msg = inputField.getText().trim();
            if (!msg.isEmpty()) {
                String fullMsg = studentId + "|" + msg;
                channel.basicPublish(RabbitConfig.EXCHANGE_TO_ADMIN, "", null, fullMsg.getBytes(StandardCharsets.UTF_8));
                chatArea.appendText("[Tôi]: " + msg + "\n");
                inputField.clear();
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    @Override
    public void stop() throws Exception {
        channel.close();
        super.stop();
    }

    public static void main(String[] args) {
        launch(args);
    }
}
