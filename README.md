# Projet de Traitement de Données en Temps Réel avec Kafka Streams

Ce projet démontre l'utilisation d'Apache Kafka et de la bibliothèque Kafka Streams pour construire des pipelines de traitement de données en temps réel. Il est divisé en deux exercices principaux basés sur le TP de "Big Data Processing".

## Technologies Utilisées

* Java 21
* Spring Boot 3
* Apache Kafka
* Kafka Streams
* Maven
* Docker

---

## Exercice 1 : Analyse de Données Météorologiques

### Objectif

Développer une application Kafka Streams qui consomme des données météorologiques, filtre les températures élevées (> 30°C), convertit les températures de Celsius en Fahrenheit, et calcule la température et l'humidité moyennes par station.

### Résultats

#### Environnement Docker et Code
L'environnement Kafka a été déployé via Docker, et la logique de traitement a été implémentée en Java.

<img width="1512" height="982" alt="ex1_docker_dashboard" src="https://github.com/user-attachments/assets/0a1447b3-3e6e-4400-9be0-c3f4db3283d4" />

*Figure 1 : Environnement Kafka et Zookeeper fonctionnant sur Docker.*

<img width="1007" height="883" alt="ex1_code_weather_analysis" src="https://github.com/user-attachments/assets/1a4ff515-fc63-49f7-a36a-a5fafd5ecf27" />

*Figure 2 : Logique principale au sein de l'application `WeatherAnalysis.java`.*

---

#### Résultats Finaux
L'application publie avec succès les données agrégées dans le topic `station-averages`.

<img width="1512" height="467" alt="ex1_final_results" src="https://github.com/user-attachments/assets/1111de39-5989-412e-b7df-e8d46b25598a" />

*Figure 3 : Le `kafka-console-consumer` affichant les moyennes finales par station.*

---

## Exercice 2 : Analyse de Clics en Temps Réel

### Objectif

Construire une application web full-stack avec Spring Boot pour suivre les clics des utilisateurs en temps réel. Le système se compose d'un producteur web, d'un processeur Kafka Streams pour l'agrégation, et d'une API REST pour afficher le décompte final.

### Résultats

#### Interface Utilisateur et Production d'Événements
L'interface web permet aux utilisateurs de générer des événements de clic qui sont envoyés au topic Kafka `clicks`.

<img width="1624" height="985" alt="ex2 - Click button page" src="https://github.com/user-attachments/assets/25fa49e2-a04a-436b-bc44-91cf459ead90" />

*Figure 4 : L'interface utilisateur pour générer des événements.*

<img width="1512" height="949" alt="ex2 - checking count" src="https://github.com/user-attachments/assets/04340e99-9fb4-4264-993d-ace968670800" />

*Figure 5 : Preuve que les messages de clics sont bien reçus dans le topic `clicks`.*

---

#### Traitement de Flux et Agrégation
L'application Kafka Streams traite les clics et publie le décompte agrégé dans le topic `click-counts`.

<img width="1512" height="949" alt="ex2 - checking click" src="https://github.com/user-attachments/assets/19ecaa7b-e7b4-4015-b530-7dfb9e6edcba" />

*Figure 6 : Le décompte agrégé en temps réel dans le topic `click-counts`.*

---

#### Résultat Final de l'API
L'API REST expose le décompte final, complétant ainsi le pipeline de données de bout en bout.

<img width="1624" height="985" alt="ex2 - Count page" src="https://github.com/user-attachments/assets/de1f6a73-012f-4db6-ad44-1d5687213d6e" />

*Figure 7 : Le décompte total des clics affiché par le point de terminaison de l'API REST.*

---

## Instructions de Lancement

### Prérequis

* Java 21+
* Maven 3.8+
* Docker et Docker Compose

### Étapes

1.  **Démarrer l'environnement Kafka :**
    *Assurez-vous que vos conteneurs Docker Kafka et Zookeeper sont en cours d'exécution.*

2.  **Créer les topics Kafka pour l'Exercice 2 :**
    ```bash
    # Créer le topic pour les clics bruts
    docker exec -it kafka kafka-topics --create --topic clicks --bootstrap-server localhost:9092

    # Créer le topic pour les décomptes agrégés
    docker exec -it kafka kafka-topics --create --topic click-counts --bootstrap-server localhost:9092
    ```

3.  **Lancer l'application Spring Boot (Exercice 2) :**
    ```bash
    cd Exercice-2-Click-Analytics/TP5-Kafka-Streams/
    mvn spring-boot:run
    ```

4.  **Accéder à l'application :**
    * Interface utilisateur : `http://localhost:8080`
    * API de décompte : `http://localhost:8080/clicks/count`
