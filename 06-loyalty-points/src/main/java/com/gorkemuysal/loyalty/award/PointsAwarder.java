package com.gorkemuysal.loyalty.award;

import com.gorkemuysal.loyalty.OrderPaid;

// Bir OrderPaid olayı için puan verme stratejisi
public interface PointsAwarder {

    int POINTS_PER_ORDER = 10;

    void award(OrderPaid event);
}