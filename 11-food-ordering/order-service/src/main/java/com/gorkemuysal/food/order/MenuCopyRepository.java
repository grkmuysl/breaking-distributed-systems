package com.gorkemuysal.food.order;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface MenuCopyRepository extends JpaRepository<MenuCopyItem, UUID> {
}