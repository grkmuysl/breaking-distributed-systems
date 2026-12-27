# Beş servis için tek tarif. Hangi servisin paketleneceğini SERVICE argümanı seçer:
#   docker build --build-arg SERVICE=order-service -t food/order-service .
# Önce ./mvnw package ile jar'lar üretilmiş olmalı.
FROM eclipse-temurin:25-jre
ARG SERVICE
WORKDIR /app
COPY ${SERVICE}/target/${SERVICE}-0.0.1-SNAPSHOT.jar app.jar
# exec biçimi: java doğrudan 1 numaralı süreç olur, docker kill/stop sinyalleri ona gider
ENTRYPOINT ["java", "-jar", "app.jar"]