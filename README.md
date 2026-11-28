# Compte rendu : TP Event-Driven Architecture avec Kafka, Spring Cloud Stream et Kafka Streams

**Nom / Prénom :** SIHAM TAYEBI
**Filière / Groupe :** BDCCII
**Module :** Architectures pilotées par les événements (Event-Driven Architecture)
**Date :** 20/10/2026

---

## 1. Objectif du TP

Ce TP met en place une chaîne complète de traitement d'événements en temps réel. Les étapes sont les suivantes :

1. démarrer un broker **Kafka** (sans Docker, puis avec Docker) et le tester en ligne de commande ;
2. développer avec **Spring Cloud Stream** un *producer* (REST), un *consumer* et un *supplier* ;
3. faire du **Real Time Stream Processing** avec **Kafka Streams** ;
4. afficher les résultats en temps réel dans une **page web**.

Les événements manipulés sont des `PageEvent`. Chacun est défini par le **nom de la page**, l'**utilisateur** qui l'a visitée, la **date** de visite et la **durée** de visite (en ms). Le TP utilise deux pages (`P1`, `P2`) et deux utilisateurs (`U1`, `U2`).

## 2. Architecture réalisée

```
Navigateur ──GET /publish──► REST Controller ──StreamBridge──► Topic T2 ──► Consumer (affiche l'événement)

Supplier (1 événement / 200 ms) ──► Topic T3 ──► Kafka Streams (filter, map, groupBy, window 5 s, count)
                                                        │
                                                        ├──► Topic T4 (résultat)
                                                        └──► State store "count-store"
                                                                   │
Page index.html ◄──SSE (1 fois/s)── GET /analytics ◄───────────────┘
```

| Topic | Rôle |
|-------|------|
| `T1` | Test avec `kafka-console-producer` et `kafka-console-consumer` |
| `T2` | Messages publiés par le REST Controller, lus par le Consumer Spring |
| `T3` | Flux continu produit par le Supplier |
| `T4` | Résultat du traitement Kafka Streams (nombre de visites par page) |

---

## 3. Partie 1 : Kafka sans Docker

### 3.1 Étapes réalisées

1. Téléchargement et décompression de Kafka.
2. Démarrage de **Zookeeper**, puis du **broker Kafka**. Sous Windows, on utilise les scripts `.bat` du dossier `bin\windows`. Sous Linux et macOS, on utilise les scripts `.sh` du dossier `bin`.
3. Test avec le producer et le consumer en console.

Le projet a été créé dans IntelliJ :

![img.png](images/img.png)

Pour l'installation avec Docker, j'ai aussi écrit un premier fichier `docker-compose.yml` (version 7.3.0, avec deux listeners : `PLAINTEXT` pour mon poste et `PLAINTEXT_INTERNAL` pour les conteneurs) :

```yaml
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.3.0
    container_name: bdcc-siham-zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  broker:
    image: confluentinc/cp-kafka:7.3.0
    container_name: bdcc-kafka-siham-broker
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_INTERNAL:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092,PLAINTEXT_INTERNAL://broker:29092
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,PLAINTEXT_INTERNAL://0.0.0.0:29092
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT_INTERNAL
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
```

On démarre les conteneurs avec `docker compose up -d`. Les conteneurs apparaissent ensuite dans Docker Desktop :

![img_2.png](images/img_2.png)

![img_1.png](images/img_1.png)

### 3.2 Commandes sans Docker (Windows)

```bash
# Zookeeper
bin\windows\zookeeper-server-start.bat config\zookeeper.properties

# Broker Kafka
bin\windows\kafka-server-start.bat config\server.properties

# Consumer (terminal 1)
bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic T1

# Producer (terminal 2)
bin\windows\kafka-console-producer.bat --bootstrap-server localhost:9092 --topic T1
```

> **Capture à insérer :** les deux terminaux (le producer envoie « hello », le consumer le reçoit).

---

## 4. Partie 2 : Kafka avec Docker

### 4.1 Fichier `docker-compose.yml`

À la racine du projet, le fichier démarre deux conteneurs : `bdcc-zookeeper` et `bdcc-kafka-broker` (port 9092 exposé). Le broker dépend de Zookeeper.

```yaml
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.4.0
    container_name: bdcc-zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000

  broker:
    image: confluentinc/cp-kafka:7.4.0
    container_name: bdcc-kafka-broker
    ports:
      - "9092:9092"
    depends_on:
      - zookeeper
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_INTERNAL:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092,PLAINTEXT_INTERNAL://broker:29092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
```

### 4.2 Démarrage et vérification

```bash
docker compose up -d     # démarre zookeeper et le broker (télécharge les images au premier lancement)
docker ps                # vérifie que les conteneurs tournent
```

![img_3.png](images/img_3.png)

### 4.3 Tests avec les outils en ligne de commande (dans le conteneur)

**Consommer les messages du topic `R2` :**

```bash
docker exec -it bdcc-kafka-broker kafka-console-consumer --bootstrap-server localhost:9092 --topic R2
```

![img_4.png](images/img_4.png)

**Produire des messages dans le topic `R2`** (dans un autre terminal) :

```bash
docker exec -it bdcc-kafka-broker kafka-console-producer --bootstrap-server localhost:9092 --topic R2
```

![img_6.png](images/img_6.png)

![img_5.png](images/img_5.png)

**Remarque :** lorsque j'arrête le consumer puis que je le relance, il n'affiche que les nouveaux messages. Pour relire tout l'historique, il faut ajouter `--from-beginning` :

![img_7.png](images/img_7.png)

```bash
docker exec -it bdcc-kafka-broker kafka-console-consumer --bootstrap-server localhost:9092 --topic R2 --from-beginning
```

![img_8.png](images/img_8.png)

**Relire tous les messages du topic `T1` depuis le début :**

```bash
docker exec -it bdcc-kafka-broker kafka-console-consumer --bootstrap-server localhost:9092 --topic T1 --from-beginning
```

**Consommer les messages du topic `R66` avec leurs clés.** Les désérialiseurs doivent correspondre aux types réels (clé `String`, valeur `Long`) :

```bash
docker exec --interactive --tty bdcc-kafka-broker kafka-console-consumer --bootstrap-server localhost:9092 --topic R66 --property print.key=true --property print.value=true --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer --property value.deserializer=org.apache.kafka.common.serialization.LongDeserializer
```

![img_9.png](images/img_9.png)

**Lister les topics existants :**

```bash
docker exec --interactive --tty bdcc-kafka-broker kafka-topics --bootstrap-server localhost:9092 --list
```

![img_10.png](images/img_10.png)

**Ce que j'ai observé :**
- Le message tapé dans le producer apparaît dans le consumer avec un **léger décalage**, car le consumer fonctionne par **polling** (environ 1 s).
- Sans option, le consumer ne reçoit que les **nouveaux** messages. Avec `--from-beginning`, il relit tout l'historique du topic.

---

## 5. Partie 3 : Spring Cloud Stream et Kafka Streams

### 5.1 Création du projet

Le projet est un projet **Maven**, en **Java 21**, créé avec Spring Initializr dans IntelliJ. Dépendances :

- Spring Web
- Lombok (optionnel)
- Spring for Apache Kafka
- Spring for Apache Kafka Streams
- Spring Cloud Stream
- `spring-cloud-stream-binder-kafka` et `spring-cloud-stream-binder-kafka-streams`

> **À retenir :** Spring Cloud Stream rend le code **indépendant du broker** (Kafka, RabbitMQ, etc.). Seul le *binder* change.

### 5.2 L'événement `PageEvent`

```java
public record PageEvent(String name, String user, Date date, long duration) {}
```

### 5.3 Producer : REST Controller

La méthode `publish` crée un `PageEvent` aléatoire : l'utilisateur est U1 ou U2 (50 % de chance chacun), et la durée est aléatoire. L'événement est ensuite envoyé dans le topic passé en paramètre, grâce à `StreamBridge`.

```java
@RestController
public class PageEventController {

    @Autowired
    private StreamBridge streamBridge;

    @GetMapping("/publish")
    public PageEvent publish(String name, String topic) {
        PageEvent pageEvent = new PageEvent(
                name,
                Math.random() > 0.5 ? "U1" : "U2",
                new Date(),
                10 + new Random().nextInt(10000));
        streamBridge.send(topic, pageEvent);
        return pageEvent;
    }
}
```

**Test :** `http://localhost:8081/publish?name=P1&topic=T2`. Le JSON de l'événement s'affiche dans le navigateur, et le message apparaît dans un consumer console lancé sur `T2`.

![img_11.png](images/img_11.png)

**Remarque :** le navigateur envoie une requête à chaque actualisation de la page. Ce contrôleur publie donc directement un message dans Kafka à chaque appel. Pour lire ces messages, il faut un consumer côté Spring, que je crée dans la section suivante.

```bash
docker exec -it bdcc-kafka-siham-broker kafka-console-consumer --bootstrap-server localhost:9092 --topic T2
```

![img_12.png](images/img_12.png)

### 5.4 Consumer

Un *consumer* est une fonction qui a une **entrée** et **pas de sortie**. Elle doit être déclarée comme `@Bean`.

```java
@Component
public class PageEventHandler {

    @Bean
    public Consumer<PageEvent> pageEventConsumer() {
        return input -> {
            System.out.println("*************");
            System.out.println(input.toString());
            System.out.println("*************");
        };
    }
}
```

Pour que le consumer s'abonne au topic `T2`, il faut déclarer la fonction et la destination du binding (nom du bean suivi de `-in-0`) dans `application.properties` :

```properties
spring.cloud.function.definition=pageEventConsumer
spring.cloud.stream.bindings.pageEventConsumer-in-0.destination=T2
```

Après redémarrage, le message s'affiche à la fois dans le terminal et dans la console d'IntelliJ. Le consumer est abonné au topic : il reçoit chaque message dès qu'il arrive.

![img_13.png](images/img_13.png)

### 5.5 Supplier

Un *supplier* est une fonction **sans entrée** qui **retourne une valeur**. Spring l'appelle automatiquement, par défaut toutes les secondes. Il permet de **simuler un capteur** qui produit un flux de données en continu.

```java
@Bean
public Supplier<PageEvent> pageEventSupplier() {
    return () -> new PageEvent(
            Math.random() > 0.5 ? "P1" : "P2",
            Math.random() > 0.5 ? "U1" : "U2",
            new Date(),
            10 + new Random().nextInt(10000));
}
```

```properties
spring.cloud.function.definition=pageEventConsumer;pageEventSupplier
spring.cloud.stream.bindings.pageEventSupplier-out-0.destination=T3
```

**Vérification :** avec un consumer console sur `T3`, on voit apparaître un message à chaque intervalle. Avec la valeur par défaut (1 s), le rythme est lent.

![img_14.png](images/img_14.png)

Pour accélérer la production, j'ai réduit le délai à 200 ms :

```properties
# Par défaut 1000 ms ; réduit à 200 ms
spring.cloud.stream.bindings.pageEventSupplier-out-0.producer.poller.fixed-delay=200
```

![img_14.png](images/img_14.png)

### 5.6 Kafka Streams : traitement en temps réel

Une `Function<KStream<…>, KStream<…>>` a **une entrée et une sortie**. Elle lit un flux dans un topic, calcule en temps réel, et publie le résultat dans un autre topic. Contrairement au supplier, qui ne fait que produire, la fonction Kafka Streams transforme un flux.

Le pipeline écrit comporte six étapes :

1. `filter` : garder uniquement les visites dont la durée est supérieure à 100 ms ;
2. `map` : transformer chaque événement en couple (clé = nom de la page, valeur = durée) ;
3. `groupBy` : regrouper par page (équivalent du `GROUP BY` en SQL) ;
4. `windowedBy` : fenêtre glissante de **5 secondes** ;
5. `count` : compter les visites, dans un *state store* nommé `count-store` ;
6. `toStream` et `map` : retransformer le résultat en flux (clé = nom de la page, valeur = nombre de visites).

```java
@Bean
public Function<KStream<String, PageEvent>, KStream<String, Long>> kStreamFunction() {
    return input -> input
            .filter((k, v) -> v.duration() > 100)
            .map((k, v) -> new KeyValue<>(v.name(), v.duration()))
            .groupBy((k, v) -> k, Grouped.with(Serdes.String(), Serdes.Long()))
            .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(5)))
            .count(Materialized.as("count-store"))
            .toStream()
            .map((k, v) -> new KeyValue<>(k.key(), v));
}
```

```properties
spring.cloud.function.definition=pageEventConsumer;pageEventSupplier;kStreamFunction
spring.cloud.stream.bindings.kStreamFunction-in-0.destination=T3
spring.cloud.stream.bindings.kStreamFunction-out-0.destination=T4
# Intervalle de commit : 1 s au lieu de 30 s par défaut
spring.cloud.stream.kafka.streams.binder.configuration.commit.interval.ms=1000
```

Après un premier test, la sortie apparaît sous forme de lignes séparées par page :

![img_16.png](images/img_16.png)

**Visualiser le résultat dans le topic `T4`.** La valeur est un `Long`, d'où les désérialiseurs :

```bash
docker exec -it bdcc-kafka-siham-broker kafka-console-consumer --bootstrap-server localhost:9092 --topic T4 --property print.key=true --property print.value=true --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer --property value.deserializer=org.apache.kafka.common.serialization.LongDeserializer
```

![img_17.png](images/img_17.png)

**Test intermédiaire :** avant d'ajouter le groupement et la fenêtre, j'ai testé uniquement le `filter` et le `map`. Le résultat prouve que chaque étape fonctionne séparément :

![img_18.png](images/img_18.png)

**Rappel des trois types de fonctions :**

| Type | Entrée | Sortie | Rôle dans ce TP |
|------|:------:|:------:|-----------------|
| `Supplier` | non | oui | Produit le flux de `PageEvent` (T3) |
| `Consumer` | oui | non | Affiche les événements reçus (T2) |
| `Function` | oui | oui | Kafka Streams : T3 vers T4 |

### 5.7 Exposition des résultats : endpoint `/analytics` (Server-Sent Events)

L'endpoint lit le *state store* `count-store` avec l'`InteractiveQueryService`, pour les **5 dernières secondes**, puis pousse le résultat vers le frontend **chaque seconde**, sous forme de flux `text/event-stream`.

```java
@Autowired
private InteractiveQueryService interactiveQueryService;

@GetMapping(value = "/analytics", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
public Flux<Map<String, Long>> analytics() {
    return Flux.interval(Duration.ofSeconds(1))
            .map(sequence -> {
                Map<String, Long> map = new HashMap<>();
                ReadOnlyWindowStore<String, Long> windowStore =
                        interactiveQueryService.getQueryableStore("count-store", QueryableStoreTypes.windowStore());
                Instant now = Instant.now();
                Instant from = now.minusSeconds(5);
                KeyValueIterator<Windowed<String>, Long> iterator = windowStore.fetchAll(from, now);
                while (iterator.hasNext()) {
                    KeyValue<Windowed<String>, Long> next = iterator.next();
                    map.put(next.key.key(), next.value);
                }
                return map;
            });
}
```

**Remarque :** l'endpoint ne lit pas une base de données. Il interroge un store calculé en continu par Kafka Streams.

Dans le navigateur, `http://localhost:8081/analytics` affiche le flux de résultats, un événement par seconde :

![img_19.png](images/img_19.png)

Pour vérifier le format des données envoyées, je les inspecte dans les outils de développement :

![img_20.png](images/img_20.png)

### 5.8 Application web temps réel (`static/index.html`)

Pour afficher les résultats sous forme de courbes, j'utilise la librairie **Smoothie Charts**, qui gère bien les séries temporelles. La page s'abonne à `/analytics` avec un `EventSource`. À chaque message reçu, elle récupère le compteur de `P1` et de `P2` et l'ajoute à la courbe correspondante.

```html
<!DOCTYPE html>
<html>
<head>
  <meta charset="UTF-8">
  <title>Analytics temps réel</title>
  <script src="https://cdnjs.cloudflare.com/ajax/libs/smoothie/1.36.1/smoothie.min.js"></script>
</head>
<body>
  <h2>Nombre de visites sur les 5 dernières secondes</h2>
  <canvas id="chart2" width="600" height="400"></canvas>

  <script>
    var pages = ["P1", "P2"];
    var colors = ["green", "red"];
    var courbe = [];

    var chart = new SmoothieChart({ tooltip: true });
    chart.streamTo(document.getElementById("chart2"), 500);

    pages.forEach(function (page, i) {
      courbe[i] = new TimeSeries({});
      chart.addTimeSeries(courbe[i], { strokeStyle: colors[i], lineWidth: 2 });
    });

    var source = new EventSource("/analytics");
    source.addEventListener("message", function (event) {
      var data = JSON.parse(event.data);
      pages.forEach(function (page, i) {
        courbe[i].append(new Date().getTime(), data[page]);
      });
    });
  </script>
</body>
</html>
```

**Résultat :** en ouvrant `http://localhost:8081/index.html`, on voit deux courbes (vert pour `P1`, rouge pour `P2`) qui évoluent en temps réel. Il faut environ 30 secondes avant que les premières valeurs apparaissent.

![img_20.png](images/img_20.png)

> **Capture à insérer :** la page avec les deux courbes.

**Effet du filtre :** j'ai ensuite supprimé la ligne `filter` du pipeline pour observer la différence. Sans ce filtre, tous les événements sont comptés, y compris ceux dont la durée est inférieure à 100 ms. Les courbes montrent alors davantage de visites.

```java
//  .filter((k, v) -> v.duration() > 100)
```

![img_21.png](images/img_21.png)

---

## 6. Difficultés rencontrées et solutions

| Problème | Cause | Solution |
|----------|-------|----------|
| `No such container` avec `docker exec` | Faute de frappe dans le nom du conteneur (`bdcc-kafka-siham-broker` dans un fichier, `bdcc-kafka-broker` dans l'autre) | Utiliser exactement le nom défini dans le `docker-compose.yml` utilisé, ou l'ID du conteneur (`docker ps`) |
| Aucun résultat pendant environ 30 s au démarrage | Délai de commit par défaut de Kafka Streams | Définir `commit.interval.ms=1000`. Le tout premier calcul reste un peu lent |
| Rien ne s'affiche sur `/analytics` | Fenêtre configurée à **5000 secondes** au lieu de 5 secondes (confusion entre `ofSeconds` et `ofMillis`) | Utiliser `Duration.ofSeconds(5)` |
| Le consumer de `T4` n'affiche pas de valeur lisible | Clé `String`, valeur `Long` | Ajouter `key.deserializer`, `value.deserializer` et `print.key=true` |
| Le bean n'est pas pris en compte | Fonction non déclarée | L'ajouter dans `spring.cloud.function.definition`, séparée par `;` |
| Rien n'est consommé au début | Le consumer ne lit que les nouveaux messages | Ajouter `--from-beginning` |

---

## 7. Ce que j'ai retenu

- **Kafka** est un broker de messages organisé en **topics**. Un producer écrit, et un consumer lit en faisant du *polling*.
- **Spring Cloud Stream** permet de produire et consommer sans dépendre du broker, grâce aux beans `Supplier`, `Consumer` et `Function` associés à des *bindings* (`xxx-in-0`, `xxx-out-0`).
- **Kafka Streams** permet de faire de l'analytique **en temps réel** (filtrage, transformation, regroupement, agrégation). Les **fenêtres de temps** permettent de ne regarder que les dernières secondes ou minutes.
- Un message Kafka est un couple **clé / valeur**. Il faut donc bien choisir les types et les sérialiseurs.
- Les résultats peuvent être **poussés vers le frontend** en continu grâce aux **Server-Sent Events**.

## 8. Conclusion

Ce TP m'a permis de construire une chaîne complète d'**architecture pilotée par les événements**. Un supplier simule un capteur, Kafka transporte les messages, Kafka Streams calcule en temps réel le nombre de visites par page sur une fenêtre de 5 secondes, et une page web affiche le résultat en direct.

La prochaine séance portera sur les patterns **Event Sourcing** et **CQRS** avec le framework **Axon** et Axon Server.
