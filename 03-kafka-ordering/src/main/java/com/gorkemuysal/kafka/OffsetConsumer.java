package com.gorkemuysal.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class OffsetConsumer {

    enum Mode {
        AUTO,            // enable.auto.commit=true, mesajı poll döngüsünde işle
        AUTO_ASYNC,      // enable.auto.commit=true, mesajı başka bir thread'e devret
        COMMIT_BEFORE,   // manuel: önce commit, sonra işle
        COMMIT_AFTER     // manuel: önce işle, sonra commit
    }

    static final Mode MODE = Mode.AUTO;

    static final String TOPIC = "offset-lab";
    static final int MESSAGE_COUNT = 1000;
    static final int CRASH_AFTER = 250;   // ilk çalıştırmada kaç mesaj işledikten sonra çöksün

    // Her mod kendi grubunu ve kendi "veritabanını" (dosya) kullanır
    static final String GROUP_ID = "offset-lab-" + MODE;
    static final Path PROCESSED_FILE = Path.of("processed-" + MODE + ".log");

    public static void main(String[] args) throws IOException {
        // Dosya yoksa bu ilk çalıştırma → bir yerde çökeceğiz
        boolean firstRun = !Files.exists(PROCESSED_FILE);
        System.out.printf("MODE=%s firstRun=%s%n", MODE, firstRun);

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);   // her poll en fazla 100 mesaj
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
                MODE == Mode.AUTO || MODE == Mode.AUTO_ASYNC);
        // Çöken consumer'ı Kafka 45 sn yerine 6 sn'de ölü saysın (ikinci çalıştırmada beklememek için)
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 6000);
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 2000);

        ExecutorService worker = Executors.newSingleThreadExecutor();
        int[] processed = {0};

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
             PrintWriter db = new PrintWriter(new FileWriter(PROCESSED_FILE.toFile(), true), true)) {

            consumer.subscribe(List.of(TOPIC));

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));

                if (records.isEmpty()) {
                    printSummary();
                    continue;
                }

                if (MODE == Mode.COMMIT_BEFORE) {
                    consumer.commitSync();   // "aldım" de, henüz işlemeden
                }

                for (ConsumerRecord<String, String> record : records) {
                    Runnable process = () -> {
                        sleep(20);                    // iş yapılıyor...
                        db.println(record.value());   // ...ve sonuç "veritabanına" yazıldı
                        processed[0]++;
                        if (firstRun && processed[0] == CRASH_AFTER) {
                            System.out.println("CRASH after " + CRASH_AFTER + " messages!");
                            Runtime.getRuntime().halt(1);   // kill -9 gibi: close yok, commit yok, hook yok
                        }
                    };

                    if (MODE == Mode.AUTO_ASYNC) {
                        worker.submit(process);   // işi kuyruğa at, hemen sonraki mesaja geç
                    } else {
                        process.run();
                    }
                }

                if (MODE == Mode.COMMIT_AFTER) {
                    consumer.commitSync();   // hepsi işlendi, şimdi "aldım" de
                }
            }
        }
    }

    static void printSummary() {
        try {
            List<String> lines = Files.readAllLines(PROCESSED_FILE);
            int distinct = new HashSet<>(lines).size();
            System.out.printf("SUMMARY %s: processed=%d distinct=%d lost=%d duplicated=%d%n",
                    MODE, lines.size(), distinct, MESSAGE_COUNT - distinct, lines.size() - distinct);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}