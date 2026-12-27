package com.gorkemuysal.food.order;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

// restaurant.menu'yü okuyup menü kopyasını günceller.
// Kendi grubu var: yeni bir order örneği topic'i baştan (earliest) okur ve menünün tamamını öğrenir.
@Component
class MenuListener {

    private final MenuCopyRepository menuCopy;
    private final JsonMapper json;

    MenuListener(MenuCopyRepository menuCopy, JsonMapper json) {
        this.menuCopy = menuCopy;
        this.json = json;
    }

    // Inbox gerekmez: olay ürünün son hâli, aynı olayı iki kez yazmak sonucu değiştirmez.
    // Aynı ürünün olayları aynı bölümde sırayla gelir, bu yüzden en son yazılan en güncel fiyattır.
    @KafkaListener(topics = "restaurant.menu", groupId = "order-service-menu")
    void on(ConsumerRecord<String, String> record) {
        MenuItemChanged event = json.readValue(record.value(), MenuItemChanged.class);
        menuCopy.save(new MenuCopyItem(event.itemId(), event.restaurantId(), event.name(), event.priceKurus()));
    }
}