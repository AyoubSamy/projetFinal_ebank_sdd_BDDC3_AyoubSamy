<h1 align="center">E-Bank</h1>

<p align="center"><strong>Plateforme bancaire distribuée et intelligente</strong></p>

<p align="center">Demandes de crédit multicanales, traitement événementiel et assistant conversationnel.</p>

<p align="center">
  <img alt="Java 21" src="https://img.shields.io/badge/Java-21-9a3412">
  <img alt="Spring Boot 4" src="https://img.shields.io/badge/Spring%20Boot-4-3f6212">
  <img alt="Angular 21" src="https://img.shields.io/badge/Angular-21-b91c1c">
  <img alt="Apache Kafka" src="https://img.shields.io/badge/Apache%20Kafka-%C3%A9v%C3%A9nements-334155">
  <img alt="Keycloak" src="https://img.shields.io/badge/Keycloak-OpenID%20Connect-0369a1">
</p>

<p align="center">
  Réalisé par <strong>Ayoub SAMY</strong><br>
  Big Data &amp; Cloud Computing — <strong>BDCC3</strong> · ENSET Mohammedia<br>
  Encadré par <strong>Pr. Mohamed EL YOUSSFI</strong>
</p>

---

## Sommaire

1. [Présentation du projet](#1-présentation-du-projet)
2. [Fonctionnalités principales](#2-fonctionnalités-principales)
3. [Architecture du système](#3-architecture-du-système)
4. [Technologies utilisées](#4-technologies-utilisées)
5. [Organisation du projet](#5-organisation-du-projet)
6. [Parcours de demande de crédit](#6-parcours-de-demande-de-crédit)
7. [Architecture événementielle avec Apache Kafka](#7-architecture-événementielle-avec-apache-kafka)
8. [Sécurité et gestion des accès](#8-sécurité-et-gestion-des-accès)
9. [Tableau de bord et indicateurs](#9-tableau-de-bord-et-indicateurs)
10. [Extension réalisée](#10-extension-réalisée)
11. [Installation et lancement](#11-installation-et-lancement)
12. [Comptes de démonstration](#12-comptes-de-démonstration)
13. [Scénarios de test et de démonstration](#13-scénarios-de-test-et-de-démonstration)
14. [Documentation des API](#14-documentation-des-api)
15. [Conclusion](#15-conclusion)
16. [Remerciements](#16-remerciements)

## 1. Présentation du projet

E-Bank centralise le suivi des demandes de crédit déposées depuis Angular ou, après association du compte, depuis Telegram. Chaque dépôt reçoit une référence et un statut initial « En attente ». Un conseiller accepte ou refuse ensuite le dossier en saisissant un motif. Le client retrouve le nouveau statut dans son historique et la décision dans ses notifications.

Les services Java séparent la gestion des clients, des comptes, des crédits, des notifications et de l’audit. Keycloak fournit les identités et les rôles. Les API REST traitent les interactions synchrones, tandis que Kafka transmet les événements de crédit aux services de notification et d’audit.

## 2. Fonctionnalités principales

### Espace client

- Connexion via Keycloak et consultation de la liste des comptes de démonstration, avec recherche et total des soldes.
- Saisie et confirmation d’une demande, puis affichage de sa référence.
- Historique personnel filtrable par statut et notifications de décision regroupées par jour.
- Génération d’un code de liaison Telegram à six chiffres, valable dix minutes et à usage unique.

#### Aperçu des comptes de démonstration

La liste affiche les comptes générés au démarrage et calcule le solde total du jeu de données.

![Aperçu des comptes de démonstration](docs/screenshots/02-client-dashboard.png)

### Espace conseiller

- Consultation des demandes de tous les clients, avec filtre par statut et recherche par référence, client ou canal.
- Acceptation ou refus d’une demande en attente avec motif obligatoire côté serveur.
- Tableau de bord avec répartition par statut, taux d’acceptation, délai moyen et filtre par période.
- Consultation de la chronologie d’une demande via l’API d’audit.

### Assistant conversationnel

- Sur Telegram, la commande `/credit` guide la saisie du montant et de la durée puis demande une confirmation avant l’appel MCP. `/mes_demandes` affiche les demandes du compte associé.
- Un automate Java conserve le brouillon par conversation. Les messages hors parcours sont transmis à l’agent Spring AI.
- Le code inclut un assistant web avec réponse progressive et un adaptateur Discord qui transmet les messages à l’agent. Ces intégrations nécessitent leur configuration locale.

## 3. Architecture du système

```mermaid
flowchart TB
    subgraph CANAUX["Canaux"]
        WEB["Angular"]
        TG["Telegram"]
    end
    subgraph INFRA["Identité et routage"]
        KC["Keycloak"]
        GW["API Gateway"]
        EU["Eureka"]
    end
    subgraph SERVICES["Services Spring"]
        BOT["ebank-bot · client MCP"]
        CR["credit-service · REST et MCP"]
        ACC["ebank-service"]
        CUST["customer-service"]
        NOTIF["notification-service"]
        AUD["audit-service"]
    end
    subgraph DONNEES["Persistance par service"]
        DCR[("H2 crédits et liaisons")]
        DACC[("H2 comptes")]
        DCUST[("H2 clients")]
        DNO[("H2 notifications")]
        DAU[("H2 audit")]
    end
    KAF["Kafka"]
    WEB -->|OIDC| KC
    WEB -->|REST et JWT| GW
    TG -->|Messages| BOT
    BOT -->|Jeton de service| KC
    GW -.->|Découverte| EU
    GW --> CR & ACC & CUST & NOTIF & AUD & BOT
    ACC -->|REST et Feign| CUST
    BOT -->|REST liaison et MCP crédit| CR
    CR -->|Dépôt et décision| KAF
    KAF -->|Décisions| NOTIF
    KAF -->|Dépôts et décisions| AUD
    CR --> DCR
    ACC --> DACC
    CUST --> DCUST
    NOTIF --> DNO
    AUD --> DAU
    classDef infra fill:#e0f2fe,stroke:#0369a1,color:#0c4a6e
    classDef event fill:#ffedd5,stroke:#c2410c,color:#7c2d12
    class KC,GW,EU infra
    class KAF event
```

Le localisateur de routes de la passerelle construit les chemins à partir des applications enregistrées dans Eureka et retire le préfixe du service. Les services de crédit, de notification et d’audit vérifient eux-mêmes les JWT. Angular charge les notifications via la passerelle. Le service comptes enrichit les données par un appel Feign au service client. Ces deux services exposent aussi des outils MCP pour l’agent. Le dépôt ne contient pas de serveur Spring Cloud Config.

| Microservice | Responsabilité | Port local | Communication |
| --- | --- | ---: | --- |
| `discovery-service` | Registre Eureka | 8761 | HTTP |
| `gateway-service` | Routage dynamique et CORS | 9999 | HTTP, Eureka |
| `customer-service` | Fiches clients, données de démonstration | 8056 | REST, MCP |
| `ebank-service` | Comptes bancaires, résolution du client | 8057 | REST, Feign, MCP |
| `credit-service` | Cycle du crédit, statistiques, liaisons Telegram | 8058 | REST, MCP, Kafka |
| `notification-service` | Projection des décisions dans l’espace client | 8059¹ | Kafka, REST |
| `audit-service` | Journal des événements de crédit | 8060¹ | Kafka, REST |
| `ebank-bot` | Bot Telegram, assistant web, adaptateur Discord | 8061¹ | HTTP, Telegram, Discord, MCP, OAuth 2.0 |

¹ Ports choisis pour la recette locale. Le port 8058 est celui attendu par le personnalisateur MCP du bot. Les ports 8056, 8057, 8761 et 9999 proviennent des propriétés locales et des appels du projet.

## 4. Technologies utilisées

| Catégorie | Technologies | Utilisation |
| --- | --- | --- |
| Backend | Java 21, Spring Boot 4.1.1 et 4.2.1, Maven | Services autonomes, REST, persistance |
| Frontend | Angular 21.2, TypeScript 5.9, Bootstrap 5.3, RxJS 7.8 | Interface web, formulaires et graphiques SVG |
| Sécurité | Keycloak, `keycloak-js` 26.2, Spring Security, OIDC, OAuth 2.0, JWT | Identités des utilisateurs et du bot, autorisations |
| Architecture distribuée | Spring Cloud 2025.1.3 et 2026.0.1, Eureka, Gateway WebFlux, OpenFeign | Découverte, routage, appels interservices |
| Messagerie | Spring Kafka, images Confluent Kafka et ZooKeeper 7.3.0 | Événements de dépôt et de décision |
| Assistant | Spring AI 2.0.1, MCP, intégration OpenAI, TelegramBots 6.9.7.1, adaptateur Discord | Outils distants et dialogue |
| Persistance | Spring Data JPA, Hibernate, H2 | Données séparées par service |
| Exploitation | Actuator, Springdoc OpenAPI 3.1.1 et 3.2.1, Docker Compose | Santé, documentation des API et démarrage du broker |
| Tests | Spring Boot Test, Vitest | Tests de contexte et spécifications Angular |

Les versions proviennent des POM et de `angular-front/package.json`. Le dépôt ne fixe pas de version serveur Keycloak. La recette ci-dessous utilise Keycloak 26.4.

## 5. Organisation du projet

```text
.
├── angular-front/         # Écrans, routes et clients HTTP Angular
├── discovery-service/    # Registre Eureka
├── gateway-service/      # Passerelle HTTP
├── customer-service/     # Clients, amorçage et outils MCP
├── ebank-service/        # Comptes, appels Feign et outils MCP
├── credit-service/       # Métier du crédit, liaisons, publication Kafka
├── Notification-service/ # Consommation des décisions et notifications
├── audit-service/        # Projection des événements vers le journal
├── ebank-bot/            # Agent Spring AI, client MCP et adaptateurs
├── src/                  # Application Spring Boot racine
└── docker-compose.yaml   # Kafka et ZooKeeper
```

Les services possèdent chacun un `pom.xml`. Le projet Maven racine est indépendant et ne construit pas ces services en tant que modules. Le dossier `Notification-service/` commence par une majuscule. Le nom d’application utilisé dans la recette est `notification-service`.

## 6. Parcours de demande de crédit

### 6.1 Dépôt depuis Angular

Le client se connecte via Keycloak, ouvre **Demander un crédit**, saisit un montant positif et une durée entière de 1 à 360 mois, puis confirme le récapitulatif. Angular envoie le montant et la durée. Le serveur tire l’identité du JWT, enregistre la demande avec le canal `ANGULAR` et renvoie une référence `CR-…`. L’écran **Mes demandes** permet de suivre les changements de statut.

```mermaid
sequenceDiagram
    actor C as Client
    participant W as Angular
    participant I as Keycloak
    participant G as Passerelle
    participant S as Crédit
    participant B as H2
    participant K as Kafka
    C->>W: Ouvrir une session
    W->>I: Connexion OIDC
    I-->>W: Jetons
    C->>W: Saisir puis confirmer
    W->>G: POST credit-requests avec JWT
    G->>S: Relayer le dépôt
    S->>B: Enregistrer PENDING avec le sub du JWT
    S-)K: Émettre CREDIT_REQUEST_CREATED
    S-->>G: Demande et référence
    G-->>W: Réponse HTTP
    W-->>C: Afficher la référence CR
```

#### Saisie du montant et de la durée

Le formulaire propose des valeurs rapides et une étape de confirmation.

![Saisie du montant et de la durée](docs/screenshots/03-credit-request.png)

#### Confirmation du dépôt

La référence affichée provient de la réponse du service crédit.

![Confirmation du dépôt](docs/screenshots/04-credit-confirmation.png)

#### Historique personnel

Les dossiers déposés depuis Angular apparaissent avec leur statut et, après traitement, avec le motif de décision.

![Historique personnel](docs/screenshots/05-credit-history.png)

### 6.2 Dépôt depuis Telegram via MCP

1. Dans Angular, le client génère un code puis envoie `/link CODE`. L’API vérifie le code et associe le `chatId` au sujet Keycloak enregistré lors de la génération. Le code est supprimé après usage.
2. `/credit` lance le parcours pour un chat associé. L’automate demande le montant et la durée, puis présente un récapitulatif. Un refus, `/cancel` ou une inactivité de plus de dix minutes annule le brouillon. L’expiration est vérifiée au message suivant.
3. Une réponse « oui » ou un synonyme accepté déclenche la relecture du lien d’identité et l’appel `submitCreditRequest`. L’outil utilise le même service métier que le dépôt web avec le canal `TELEGRAM`.
4. Le bot renvoie la référence avec le statut « En attente ». La commande `/mes_demandes` utilise `getMyCreditRequests` pour lire les dossiers liés au sujet.

```mermaid
sequenceDiagram
    actor C as Client
    participant W as Angular
    participant B as Bot Telegram
    participant R as REST crédit
    participant M as MCP crédit
    participant S as Métier crédit
    C->>W: Générer un code
    W->>R: POST /telegram/link-code via Gateway
    R-->>W: Code temporaire
    C->>B: /link CODE
    B->>R: Associer le chat avec le jeton BOT
    R-->>B: Identité associée
    C->>B: /credit, montant et durée
    B-->>C: Récapitulatif
    alt Confirmation explicite
        C->>B: oui
        B->>R: Relire le lien du chat
        B->>M: submitCreditRequest avec le jeton BOT
        M->>S: Créer la demande TELEGRAM
        S-->>M: Référence
        M-->>B: Référence
        B-->>C: Demande enregistrée
    else Refus ou annulation
        C->>B: non ou /cancel
        B-->>C: Brouillon annulé
    end
```

#### Association du compte Telegram

L’écran client permet de générer le code. La capture montre l’écran avant la génération du code à usage unique.

![Association du compte Telegram](docs/screenshots/06-telegram-linking.png)

### 6.3 Traitement par le conseiller

Dans **Demandes**, le conseiller retrouve les dossiers en attente et saisit un motif avant d’accepter ou de refuser. Le backend rejette un motif vide, même si le champ affiche « optionnel ». Il renvoie `409` si le dossier est déjà traité. La décision persiste le statut, le motif, la date et le nom du conseiller. Le consommateur de notifications reçoit ensuite l’événement `CREDIT_REQUEST_DECIDED` et crée un message consultable dans Angular.

#### Décision motivée

Le conseiller retrouve les dossiers et le motif conservé après traitement.

![Décision motivée](docs/screenshots/08-credit-decision.png)

#### Notification après la décision

Dans l’espace client, les messages affichent la référence et le motif reçus à la suite de la décision.

![Notification après la décision](docs/screenshots/09-notifications.png)

## 7. Architecture événementielle avec Apache Kafka

Le fichier [docker-compose.yaml](docker-compose.yaml) démarre un broker et ZooKeeper. Kafka annonce `localhost:9092` aux processus sur l’hôte et `broker:29092` aux conteneurs du réseau Compose. Les deux topics sont déclarés par `KafkaTopicsConfig` avec une partition et un facteur de réplication de 1.

| Topic | Producteur | Consommateur | Événement |
| --- | --- | --- | --- |
| `credit.request.created` | `credit-service` | `audit-service` | `CREDIT_REQUEST_CREATED` |
| `credit.request.decided` | `credit-service` | `notification-service` et `audit-service` | `CREDIT_REQUEST_DECIDED` |

Les identifiants de groupe ne figurent pas dans les sources suivies. La recette locale définit `ebank-notifications` et `ebank-audit` via `SPRING_KAFKA_CONSUMER_GROUP_ID`, pour une consommation indépendante des décisions.

Le producteur génère un UUID `eventId` par événement et utilise la référence comme clé Kafka. Il sérialise le DTO `CreditEvent` en JSON. Ce message illustre une décision avec des valeurs fictives.

```json
{
  "eventId": "713de309-498d-4eab-a001-ae4bdd3e2011",
  "type": "CREDIT_REQUEST_DECIDED",
  "reference": "CR-4A6D891B",
  "ownerSub": "0a2e7f90-de74-42ed-9b59-a11c67040577",
  "amount": 25000,
  "durationMonths": 24,
  "status": "ACCEPTED",
  "decisionReason": "Dossier complet.",
  "channel": "ANGULAR",
  "occurredAt": "2026-12-27T14:05:00Z"
}
```

Le producteur déclenche l’envoi asynchrone après `repository.save`. La sauvegarde H2 et la publication Kafka sont deux opérations distinctes. Une panne du producteur peut donc laisser une demande enregistrée sans événement correspondant.

Si le consommateur de notifications est arrêté, les décisions publiées peuvent rester dans Kafka selon sa politique de rétention. Au redémarrage avec le même groupe, le consommateur reprend aux offsets validés. La recette utilise `earliest` en l’absence d’offset utilisable. Le consommateur cherche d’abord `eventId` et H2 impose l’unicité de cette colonne. Lors d’un rejeu, conserver exactement le même `eventId`. Un nouvel UUID serait traité comme un autre événement. L’audit suit le même principe.

## 8. Sécurité et gestion des accès

Angular initialise l’adaptateur Keycloak en mode `check-sso`. Un intercepteur joint le jeton d’accès aux appels HTTP et l’adaptateur tente de le renouveler à l’approche de l’expiration. Le bot utilise le flux OAuth 2.0 `client_credentials` d’un client confidentiel.

Les services de crédit, notification et audit sont des serveurs de ressources Spring Security sans session HTTP. Ils valident le JWT à partir de l’émetteur configuré et transforment `realm_access.roles` en autorités. Les gardes Angular contrôlent la navigation. Les contrôleurs et filtres Spring vérifient les droits sur les appels transmis par la passerelle ou adressés directement aux services.

| Fonctionnalité | Client | Conseiller |
| --- | --- | --- |
| Consulter les comptes de démonstration | Oui | Oui |
| Déposer une demande sur le web | Oui | — |
| Consulter une demande par référence | Son propre dossier | Tout dossier |
| Consulter l’historique et les notifications personnels | Oui | — |
| Générer un code de liaison Telegram | Oui | — |
| Lister et traiter toutes les demandes | — | Oui |
| Consulter le tableau de bord et l’audit | — | Oui |

Le `sub` du JWT filtre les demandes et notifications personnelles et contrôle l’accès par référence. Le bot résout l’identité via le lien Telegram enregistré. Ses appels à `/telegram/link`, `/telegram/links/{chatId}` et `/mcp` requièrent l’autorité `BOT`. Le filtre MCP écarte `submitCreditRequest` et `getMyCreditRequests` des outils proposés au modèle. `CreditService` contient aussi des méthodes métier annotées `@McpTool`. Le catalogue effectivement proposé à l’agent dépend du scan Spring AI.

Les API clients, comptes et conversation ne définissent pas les mêmes restrictions métier dans le code. La liste de comptes est un catalogue de démonstration sans filtre sur le `sub` Keycloak. L’isolation concerne les demandes et les notifications. Le CORS ouvert et les consoles H2 activables correspondent à un usage local.

#### Connexion Keycloak

La page de connexion du realm local est affichée avant toute saisie d’identifiants.

![Connexion Keycloak](docs/screenshots/01-authentication.png)

## 9. Tableau de bord et indicateurs

L’API `GET /credit-requests/stats` sélectionne les demandes dont la date de création (`createdAt`) est comprise entre `from` et `to`. Elle compte leur statut actuel et calcule la moyenne de `decidedAt − createdAt`, en secondes, sur les dossiers traités. Elle renvoie zéro si le périmètre ne contient aucune décision.

Angular présente les volumes et un graphique en anneau. Le taux d’acceptation correspond aux dossiers acceptés divisés par les dossiers décidés, arrondi en pourcentage. L’écran propose une période personnalisée ainsi que les raccourcis Aujourd’hui, 7 jours, 30 jours et Tout.

#### Indicateurs du conseiller

Les cartes et l’anneau reflètent les décisions enregistrées pendant la démonstration.

![Indicateurs du conseiller](docs/screenshots/07-advisor-dashboard.png)

## 10. Extension réalisée

Le [service d’audit](audit-service/) lit les deux topics dans un groupe distinct et conserve le type d’événement, la référence, le canal, le statut, le montant, la durée, le motif éventuel, l’horodatage métier et l’UUID utilisé pour écarter les doublons. L’API `GET /AUDIT-SERVICE/audit/{reference}` retourne au conseiller les entrées par ordre chronologique. L’extension est exposée par l’API.

## 11. Installation et lancement

### Prérequis et configuration

- JDK **21** et Maven. La recette utilise Maven **3.9.9**. Les distributions propres aux wrappers sont indiquées dans les fichiers `.mvn/wrapper/maven-wrapper.properties` de chaque module.
- Node.js **20.19+** sur la branche 20, **22.12+** sur la branche 22, ou **24+**, selon la CLI verrouillée. Le projet déclare `npm@11.13.0`. `npm ci` installe Angular CLI localement.
- Docker et Docker Compose v2. Le module conversationnel requiert également un jeton Telegram et une clé OpenAI pour ses intégrations.

Les `application.properties` sont ignorés par Git. Le dépôt ne fournit ni export de realm ni script SQL d’amorçage. La recette PowerShell rétablit les paramètres nécessaires via les arguments et variables de Spring.

| Variable | Description | Exemple local |
| --- | --- | --- |
| `SPRING_APPLICATION_NAME` | Nom enregistré dans Eureka | `credit-service` |
| `SERVER_PORT` | Port du service | `8058` |
| `SPRING_CLOUD_CONFIG_ENABLED` | Usage du client Config | `false` |
| `SPRING_DATASOURCE_URL` | Base H2 locale | `jdbc:h2:file:./data/credit-db` |
| `SPRING_JPA_HIBERNATE_DDL_AUTO` | Mode de gestion du schéma local | `update` |
| `SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_ISSUER_URI` | Émetteur JWT | `http://localhost:8180/realms/enset-bdcc-realme` |
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | Broker depuis l’hôte | `localhost:9092` |
| `SPRING_KAFKA_CONSUMER_GROUP_ID` | Groupe propre au consommateur | `ebank-notifications` ou `ebank-audit` |
| `SPRING_KAFKA_CONSUMER_AUTO_OFFSET_RESET` | Point de départ en l’absence d’offset utilisable | `earliest` |
| `SPRING_AI_MCP_SERVER_PROTOCOL` | Transport des serveurs MCP | `streamable` |
| `TELEGRAM_TOKEN` | Jeton du bot Telegram | `<jeton-du-bot>` |
| `DISCORD_TOKEN` | Jeton de l’adaptateur Discord, si ce canal est activé | `<jeton-discord>` |
| `BOT_KEYCLOAK_TOKEN_URL` | Point d’accès OAuth 2.0 du bot | `http://localhost:8180/realms/enset-bdcc-realme/protocol/openid-connect/token` |
| `BOT_KEYCLOAK_CLIENT_ID` | Client confidentiel choisi | `ebank-bot` |
| `BOT_KEYCLOAK_CLIENT_SECRET` | Secret du client Keycloak | `<secret-du-client>` |
| `CREDIT_BASE_URL` | API REST directe utilisée par le bot | `http://localhost:8058` |
| `SPRING_AI_OPENAI_API_KEY` | Clé de l’intégration OpenAI | `<clé-openai>` |

### Lancement de l’infrastructure

```powershell
docker compose up -d --no-build
docker compose ps
docker compose logs --tail 30 broker
```

Utiliser un Keycloak local accessible sur le port 8180. Pour lancer une instance de développement, renseigner au préalable les variables d’administration `KC_BOOTSTRAP_ADMIN_USERNAME` et `KC_BOOTSTRAP_ADMIN_PASSWORD` dans le terminal.

```powershell
docker run -d --name ebank-keycloak -p 127.0.0.1:8180:8080 -e KC_BOOTSTRAP_ADMIN_USERNAME -e KC_BOOTSTRAP_ADMIN_PASSWORD quay.io/keycloak/keycloak:26.4 start-dev
```

### Configuration de Keycloak

Dans la console `http://localhost:8180`, créer le realm `enset-bdcc-realme` et les rôles de realm `CLIENT`, `ADVISOR` et `BOT`. Si vous disposez d’un export autorisé du realm, importer son JSON et vérifier les valeurs suivantes.

1. Créer le client OIDC public `ecom-client-ang` avec le flux standard et PKCE `S256`. Définir `http://localhost:4200/*` comme URI de redirection et de retour après déconnexion et `http://localhost:4200` comme origine web.
2. Créer les comptes de démonstration et leur attribuer des rôles de realm.
3. Pour Telegram, créer un client OIDC confidentiel, activer son compte de service et lui attribuer le rôle de realm `BOT`. Les rôles doivent figurer dans `realm_access.roles` du jeton.

### Lancement des microservices

Depuis la racine, définir cette fonction dans chacun des terminaux dédiés aux services. Elle compile le POM du module avant de démarrer son JAR.

```powershell
function Start-EbankModule {
  param([string]$Module, [string[]]$Options = @())

  mvn -f "$Module/pom.xml" -DskipTests package
  if ($LASTEXITCODE -ne 0) { throw "Compilation en échec : $Module" }

  $jar = Get-ChildItem "$Module/target/*.jar" |
    Sort-Object LastWriteTime -Descending | Select-Object -First 1
  if (-not $jar) { throw "JAR introuvable : $Module" }

  java -jar $jar.FullName @Options
}
```

Démarrer Eureka, attendre son état `UP`, puis démarrer le service client. Attendre son enregistrement dans Eureka avant le service comptes, qui consulte les clients via Feign lorsqu’il amorce les données. Chaque appel ci-dessous occupe son propre terminal.

```powershell
# Terminal Eureka
Start-EbankModule -Module discovery-service -Options @(
  '--spring.application.name=discovery-service', '--server.port=8761',
  '--eureka.client.fetch-registry=false', '--eureka.client.register-with-eureka=false'
)
```

```powershell
# Terminal clients
Start-EbankModule -Module customer-service -Options @(
  '--spring.application.name=customer-service', '--server.port=8056',
  '--spring.cloud.config.enabled=false', '--spring.ai.mcp.server.protocol=streamable',
  '--spring.datasource.url=jdbc:h2:mem:customers-db'
)
```

```powershell
# Terminal comptes
Start-EbankModule -Module ebank-service -Options @(
  '--spring.application.name=ebank-service', '--server.port=8057',
  '--spring.cloud.config.enabled=false', '--spring.ai.mcp.server.protocol=streamable',
  '--spring.datasource.url=jdbc:h2:mem:accounts-db'
)
```

Démarrer le crédit une fois Kafka et Keycloak disponibles. Les consommateurs peuvent démarrer en parallèle après la création des topics. Définir les propriétés communes suivantes dans chacun des trois terminaux.

```powershell
$env:SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_ISSUER_URI = 'http://localhost:8180/realms/enset-bdcc-realme'
$env:SPRING_KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
$env:SPRING_JPA_HIBERNATE_DDL_AUTO = 'update'
```

<details>
<summary>Commandes du crédit, des notifications, de l’audit et de la passerelle</summary>

```powershell
# Terminal crédit
Start-EbankModule -Module credit-service -Options @(
  '--spring.application.name=credit-service', '--server.port=8058',
  '--spring.datasource.url=jdbc:h2:file:./data/credit-db',
  '--spring.ai.mcp.server.protocol=streamable', '--server.error.include-message=always'
)
```

```powershell
# Terminal notifications
Start-EbankModule -Module Notification-service -Options @(
  '--spring.application.name=notification-service', '--server.port=8059',
  '--spring.datasource.url=jdbc:h2:file:./data/notification-db',
  '--spring.kafka.consumer.group-id=ebank-notifications',
  '--spring.kafka.consumer.auto-offset-reset=earliest'
)
```

```powershell
# Terminal audit
Start-EbankModule -Module audit-service -Options @(
  '--spring.application.name=audit-service', '--server.port=8060',
  '--spring.datasource.url=jdbc:h2:file:./data/audit-db',
  '--spring.kafka.consumer.group-id=ebank-audit',
  '--spring.kafka.consumer.auto-offset-reset=earliest'
)
```

```powershell
# Terminal passerelle
Start-EbankModule -Module gateway-service -Options @(
  '--spring.application.name=gateway-service', '--server.port=9999'
)
```

</details>

Les H2 en mémoire des comptes et clients sont réinitialisées au redémarrage et les données de démonstration sont recréées par les `CommandLineRunner`. Les H2 fichier de la recette conservent les crédits, les liaisons, les notifications et l’audit. Pour une démo isolée, utiliser des chemins H2 propres à cette session.

### Lancement du frontend

```powershell
Set-Location angular-front
npm ci
npm start
```

Ouvrir [http://localhost:4200](http://localhost:4200). Vérifier que les services sont enregistrés dans Eureka. La passerelle rafraîchit son registre périodiquement.

### Configuration de Kafka

Une fois le service crédit démarré, vérifier les deux topics et les groupes qui consomment déjà.

```powershell
docker compose exec -T broker kafka-topics --bootstrap-server broker:29092 --list
docker compose exec -T broker kafka-consumer-groups --bootstrap-server broker:29092 --list
```

Pour examiner les offsets du groupe de notification, exécuter dans le broker `kafka-consumer-groups --bootstrap-server broker:29092 --describe --group ebank-notifications`.

### Configuration du chatbot Telegram

Renseigner `TELEGRAM_TOKEN`, `BOT_KEYCLOAK_CLIENT_SECRET` et `SPRING_AI_OPENAI_API_KEY` via le terminal ou le gestionnaire de secrets local. Configurer le client MCP synchrone et ses connexions Streamable HTTP. Le personnalisateur MCP ajoute le jeton du bot aux appels sur le port **8058**.

```powershell
$env:BOT_KEYCLOAK_TOKEN_URL = 'http://localhost:8180/realms/enset-bdcc-realme/protocol/openid-connect/token'
$env:BOT_KEYCLOAK_CLIENT_ID = 'ebank-bot'
$env:CREDIT_BASE_URL = 'http://localhost:8058'

Start-EbankModule -Module ebank-bot -Options @(
  '--spring.application.name=ebank-bot', '--server.port=8061',
  '--spring.cloud.config.enabled=false', '--spring.ai.mcp.client.type=SYNC',
  '--spring.ai.mcp.client.streamable-http.connections.credit.url=http://localhost:8058',
  '--spring.ai.mcp.client.streamable-http.connections.clients.url=http://localhost:8056',
  '--spring.ai.mcp.client.streamable-http.connections.comptes.url=http://localhost:8057'
)
```

L’inscription auprès de Telegram se fait au démarrage du bot. Utiliser un jeton et une conversation de démonstration autorisés. Le nom de bot utilisé par le projet se trouve dans la classe `TelegramBot`. L’adaptateur Discord utilise sa propre configuration si ce canal est activé.

### Vérification du démarrage

| Service | URL locale ou adresse | Description |
| --- | --- | --- |
| Angular | `http://localhost:4200` | Interface web |
| Keycloak | `http://localhost:8180/realms/enset-bdcc-realme/.well-known/openid-configuration` | Métadonnées OIDC et émetteur |
| Eureka | `http://localhost:8761` | Registre des instances |
| Passerelle | `http://localhost:9999/actuator/health` | Santé de la passerelle |
| Clients | `http://localhost:8056/actuator/health` | Santé du service client |
| Comptes | `http://localhost:8057/actuator/health` | Santé du service comptes |
| Crédit | `http://localhost:8058/actuator/health` | Santé du service crédit |
| Notifications | `http://localhost:8059/actuator/health` | Santé du service de notification |
| Audit | `http://localhost:8060/actuator/health` | Santé du service d’audit |
| Bot | `http://localhost:8061/actuator/health` | Santé après configuration des intégrations |
| Kafka | `localhost:9092` | Connexion Kafka depuis l’hôte |

## 12. Comptes de démonstration

Créer des utilisateurs fictifs dans le realm local. Le dépôt ne provisionne pas de comptes de connexion. Les identifiants suivants servent à reproduire la recette.

| Rôle | Identifiant | Mot de passe de démonstration |
| --- | --- | --- |
| Client | `client-demo` | À définir dans Keycloak |
| Second client | `client-demo-2` | À définir dans Keycloak |
| Conseiller | `conseiller-demo` | À définir dans Keycloak |

Dans **Users**, créer chaque compte, définir son mot de passe dans **Credentials**, puis attribuer son rôle dans **Role mapping**. Terminer les éventuelles actions requises lors de la première connexion.

## 13. Scénarios de test et de démonstration

Exécuter ces scénarios sur une instance de démonstration avec les comptes fictifs ci-dessus. La colonne « Observation » donne la couverture de la session documentée. La démonstration utilise un realm Keycloak et des bases H2 isolés. La génération du code de liaison a été vérifiée dans Angular. La conversation Telegram, l’assistant OpenAI et Discord n’ont pas été exécutés.

| Nº | Objectif | Étapes principales | Résultat attendu | Observation |
| ---: | --- | --- | --- | --- |
| 1 | Déposer dans Angular | En client, saisir 25 000 sur 24 mois puis confirmer. | Référence `CR-…`, statut `PENDING`, canal `ANGULAR`. | Vérifié dans Angular |
| 2 | Déposer via Telegram avec le même client | Générer un code, envoyer `/link CODE`, lancer `/credit`, répondre « oui » au récapitulatif. | Référence `CR-…`, canal `TELEGRAM`, même propriétaire. | Non exécuté |
| 3 | Retrouver les deux dépôts | En conseiller, rechercher les deux références dans **Demandes**. | Les deux canaux apparaissent. | Non exécuté |
| 4 | Traiter le dépôt Telegram | Saisir un motif et choisir **Accepter** ou **Refuser**. | Statut final, motif et conseiller enregistrés. | Non exécuté pour Telegram |
| 5 | Actualiser les indicateurs | Comparer les statistiques avant et après une décision dans la période de dépôt. | En attente −1, statut décidé +1, délai moyen recalculé. | Vérifié sur des décisions Angular |
| 6 | Consulter le nouveau statut | Actualiser **Mes demandes** côté client. | Nouveau statut et motif visibles. | Vérifié dans Angular |
| 7 | Recevoir une notification | Actualiser **Notifications** après la décision. | Message pour la bonne référence et le bon client. | Vérifié dans Angular |
| 8 | Vérifier l’isolation des crédits | En second client, consulter **Mes demandes** et interroger le détail API du dossier du premier client. | Dossier absent de la liste et accès au détail refusé (`403`). | Vérifié avec deux comptes fictifs |
| 9 | Interdire les statistiques au client | En client, ouvrir `/advisor/dashboard` et appeler l’API des statistiques. | Redirection Angular et réponse API `403`. | Vérifié dans Angular et via REST |
| 10 | Annuler Telegram | Saisir un montant et une durée puis envoyer `/cancel` au récapitulatif. | Aucun dépôt enregistré. | Non exécuté |
| 11 | Décider pendant une interruption | Arrêter uniquement le service de notification puis décider un dossier. | Décision enregistrée et événement disponible dans Kafka. | Vérifié avec le service de notification arrêté et l’audit actif |
| 12 | Reprendre la consommation | Relancer la notification avec le même groupe et la même base, puis actualiser l’espace client. | Le client reçoit la décision prise pendant l’arrêt. | Vérifié avec le même groupe et la même base H2 |
| 13 | Rejouer une décision | Relire un message de décision et republier exactement la même clé et le même JSON sur `credit.request.decided`. | Une notification et une entrée d’audit pour cet `eventId`. | Vérifié après republication sur Kafka |
| 14 | Démontrer l’audit | En conseiller, appeler `GET /AUDIT-SERVICE/audit/{reference}` après dépôt et décision. | Deux entrées ordonnées, création puis décision. | Vérifié via REST |

Les huit modules Maven ont été compilés dans une copie temporaire avec `-DskipTests`. L’interface a été servie depuis les sources Angular. Les tests Spring du dépôt chargent les contextes d’application et les spécifications Angular `*.spec.ts` sont exécutables via `npm test`.

## 14. Documentation des API

Les chemins sont relatifs à `http://localhost:9999`. Le premier segment correspond au nom de l’application enregistré dans Eureka, en majuscules.

| Méthode | Endpoint | Description | Accès |
| --- | --- | --- | --- |
| GET | `/EBANK-SERVICE/accounts` | Comptes de démonstration | Sans contrôle métier dans le contrôleur |
| GET | `/CUSTOMER-SERVICE/customers/{id}` | Fiche client | Sans contrôle métier dans le contrôleur |
| POST | `/CREDIT-SERVICE/credit-requests` | Déposer avec `amount` et `durationMonths` | `CLIENT` |
| GET | `/CREDIT-SERVICE/credit-requests/mine` | Demandes du sujet authentifié | `CLIENT` |
| GET | `/CREDIT-SERVICE/credit-requests/{reference}` | Détail d’une demande | Propriétaire ou `ADVISOR` |
| GET | `/CREDIT-SERVICE/credit-requests` | Liste globale | `ADVISOR` |
| PUT | `/CREDIT-SERVICE/credit-requests/{reference}/decision` | Décider avec `accepted` et `reason` | `ADVISOR` |
| GET | `/CREDIT-SERVICE/credit-requests/stats` | Indicateurs, bornes `from` et `to` facultatives au format ISO 8601 | `ADVISOR` |
| POST | `/CREDIT-SERVICE/telegram/link-code` | Générer un code de liaison | `CLIENT` |
| POST | `/CREDIT-SERVICE/telegram/link` | Associer le `chatId` à partir d’un code | `BOT` |
| GET | `/CREDIT-SERVICE/telegram/links/{chatId}` | Résoudre l’identité associée | `BOT` |
| GET | `/NOTIFICATION-SERVICE/notifications/mine` | Consulter ses notifications | `CLIENT` |
| GET | `/AUDIT-SERVICE/audit/{reference}` | Lire la chronologie d’une demande | `ADVISOR` |
| GET | `/EBANK-BOT/chat` et `/EBANK-BOT/chat-streaming` | Interroger l’assistant avec `query` | Sans contrôle métier dans le contrôleur |

Le service crédit embarque Springdoc et expose Swagger UI sur `http://localhost:8058/swagger-ui/index.html`. Les services clients, comptes et bot déclarent aussi cette dépendance.

## 15. Conclusion

E-Bank met en œuvre un parcours de crédit commun au web et à Telegram, avec des contrôles d’accès fondés sur les identités Keycloak. Kafka découple le traitement des demandes de la notification et de l’audit, tandis que MCP permet au bot d’appeler le même service métier après la confirmation du client.

## 16. Remerciements

Je tiens à remercier sincèrement Monsieur le Professeur Mohamed
EL YOUSSFI pour son encadrement, ses précieux conseils et la
richesse des connaissances qu'il a partagées avec nous tout au
long de notre formation.
