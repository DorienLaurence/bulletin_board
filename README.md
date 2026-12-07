# Replicatie implementatie

Om replicatie te ondersteunen is de architectuur veranderd. Er zijn drie processen, elk in een aparte container,
die een replica van elke partitie bevat. 

<img src="replica-architectuur.png" alt="Replica architectuur" width="500">

Om de replica's consistent te houden maken we gebruik van Raft als consensus protocol.
Elke replica krijgt een Raft node, de nodes voor eenzelfde partitie vormen een Raft groep.
De replica's (nodes) moeten onderling kunnen communiceren, dit gebeurt via RMI.

Er is een primaire replica per partitie die alle aanpassingen doorvoert, dit is ook de replica waarmee de client communiceert.
Om deze primaire replica op te stellen houden de Raft nodes een **leader election**.

Initieel zijn alle nodes followers, als de election timeout van een van de followers verloopt, wordt het een candidate.
Deze candidate vraagt aan de andere followers in de groep om stemmen. Als het de meerderheid van de stemmen ontvangt, wordt het de leader.
De leader stuurt periodiek een heartbeat naar zijn followers om te bevestigen dat hij nog aanwezig is.
Als de followers geen heartbeats meer ontvangen en hun election timeout verloopt, wordt een nieuwe election gehouden.

Een client stelt al zijn verzoeken aan de leader node*. De leader zorgt ervoor dat het verzoek ook bij zijn followers terechtkomt.
Dit gebeurt via **log replication**.
Hierbij zal, bij een verzoek van een client, de leader een entry met het verzoek toevoegen aan zijn Raft node.
Om deze entry te committen, repliceert de node het naar zijn followers. Als de meerderheid van de followers de entry registreren (in hun eigen log zetten),
is de entry gecommit. Nu past de leader zijn state aan (voert het verzoek uit) en stelt hij zijn followers hiervan op de hoogte.


\* De client hoeft niet met de leader verbonden te zijn. Als de client met een gewone follower verbonden is, zal deze follower het verzoek doorsturen naar de leader.
De client weet dus niets over de Raft logica op de server.

### Probleem

Het probleem met de huidige implementatie zit bij de leader election. De initiële elction verloopt goed en een leader wordt vastgesteld.
Als deze leader stopt, wordt een nieuwe election gestart. Deze herverkiezing is instabiel. De overblijvende replica's konden leaders kiezen en een election vondt succesvol plaats,
maar later werd opnieuw een verkiezing gestart. De oorzaak hiervan is nog onduidelijk.

### Verdere implementatie

Verdere implementatie is nog nodig. Er is nog geen rekening gehouden met verschillende crash-scenario's.
Daarnaast zijn de `ADD` en `ACK` logica wel geimplementeerd, maar nog niet getest. De `GET` logica is nog niet geimplementeerd.

Deze branch loopt ook achter op de main, er zijn zaken die hier nog niet aangepast zijn.

# Bulletin Board in Kubernetes en Docker

## 1. Opstart

### 1.1 Build-script uitvoeren

Voer in de terminal het volgende commando uit:

```bash
./build.sh
```

Als dit de foutmelding `Permission denied` geeft, geef het bestand dan uitvoeringsrechten:

```bash
chmod +x build.sh
```

Als `./build.sh` de foutmelding `required file not found` geeft, verwijder dan eventuele Windows line endings:

```bash
sed -i 's/\r$//' build.sh
```

### 1.2 Docker-image bouwen

Bouw de Docker-image (zorg ervoor dat Docker actief is):

```bash
docker build -t bulletinboard:1.0 .
```

---

## 2. Docker

### 2.1 Eén partitie starten

**Stap 1: Maak een Docker-netwerk aan.**

```bash
docker network create bbnet
```

**Stap 2: Start een partitie op het netwerk.**

```bash
docker run -d \
  --name p0 \
  --network bbnet \
  -e ROLE=server \
  -e PARTITION=0 \
  bulletinboard:1.0
```

Doe hetzelfde voor p1 en p2:

```bash
docker run -d \
  --name p1 \
  --network bbnet \
  -e ROLE=server \
  -e PARTITION=1 \
  bulletinboard:1.0
```

```bash
docker run -d \
  --name p2 \
  --network bbnet \
  -e ROLE=server \
  -e PARTITION=2 \
  bulletinboard:1.0
```

**Stap 3: Start een interactieve client.**

Een client Bob:
```bash
docker run --rm -it \
 --network bbnet \
 -v "$(pwd)/demo-kanalen/Bob:/contacts:ro" \
 -e ROLE=client \
 -e MODE=manual \
 -e SERVERS=p0:1099,p1:1099,p2:1099  \
 -e CONTACTS_DIR=/contacts \
 -e CLIENT_NAME=Bob \
 bulletinboard:1.0
```

En een client Alice:
```bash
docker run --rm -it \
 --network bbnet \
 -v "$(pwd)/demo-kanalen/Alice:/contacts:ro" \
 -e ROLE=client \
 -e MODE=manual \
 -e SERVERS=p0:1099,p1:1099,p2:1099  \
 -e CONTACTS_DIR=/contacts \
 -e CLIENT_NAME=Alice \
 bulletinboard:1.0
```

**Stap 4: Start een automatische client.**

```bash
docker run --rm \
 --network bbnet \
 -v "$(pwd)/demo-kanalen/Alice:/contacts:ro" \
 -e ROLE=client \
 -e MODE=auto \
 -e SERVERS=p0:1099,p1:1099,p2:1099  \
 -e CONTACTS_DIR=/contacts \
 -e CLIENT_NAME=Alice \
 bulletinboard:1.0
```

**Stap 5: Start een automatische read client.**

```bash
docker run --rm \
 --network bbnet \
 -v "$(pwd)/demo-kanalen/Bob:/contacts:ro" \
 -e ROLE=client \
 -e MODE=read \
 -e SERVERS=p0:1099,p1:1099,p2:1099  \
 -e CONTACTS_DIR=/contacts \
 -e CLIENT_NAME=Bob \
 bulletinboard:1.0
```

**Stap 6: Start een automatische send client.**

```bash
docker run --rm \
 --network bbnet \
 -v "$(pwd)/demo-kanalen/Alice:/contacts:ro" \
 -e ROLE=client \
 -e MODE=send \
 -e SERVERS=p0:1099,p1:1099,p2:1099  \
 -e CONTACTS_DIR=/contacts \
 -e CLIENT_NAME=Alice \
 bulletinboard:1.0
```

**Stap 7: Verwijder de partitie `p0`.**

```bash
docker rm -f p0
```

## 2.2 Drie partities en twintig clients starten

Start drie partities en twintig clients met Docker Compose:

```bash
docker compose up -d
```

Controleer de status van de containers:

```bash
docker compose ps -a
```

### Setup controleren

Bekijk de logs van de setup-container:

```bash
docker compose logs clients-setup
```

Verwachte output:

```text
clients-setup-1  | Setup completed for 20 clients.
```

### Logs van een client bekijken

Bekijk de logs van een specifieke client, bijvoorbeeld client 1:

```bash
docker compose logs bulletinboard-client-1
```

Voeg de `-f`-flag toe om de logs continu te volgen:

```bash
docker compose logs -f bulletinboard-client-1
```

### Docker Compose stoppen

Stop alle Compose-containers (clients en servers):

```bash
docker compose down
```

---

## 3. Kubernetes

### 3.1 Cluster aanmaken

Maak een Kubernetes-cluster aan met Kind:

```bash
kind create cluster --name ds-bb --config kind-config.yaml
```

Controleer of de nodes actief zijn:

```bash
kubectl get nodes
```

Verwachte output:

```text
NAME                  STATUS   ROLES           AGE   VERSION
ds-bb-control-plane   Ready    control-plane   49s   v1.37.0
ds-bb-worker          Ready    <none>          40s   v1.37.0
```

### 3.2 Docker-image laden

Laad de eerder gebouwde Docker-image in het Kind-cluster:

```bash
kind load docker-image bulletinboard:1.0 --name ds-bb
```

Controleer of de juiste Kubernetes-context actief is:

```bash
kubectl config current-context
```

Verwachte output:

```text
kind-ds-bb
```

### 3.3 Servers starten

Start de servers:

```bash
kubectl apply -f k8s/servers.yaml
```

Controleer of de serverpods actief zijn:

```bash
kubectl get pods -o wide
```

Verwachte output:

```text
NAME              READY   STATUS    RESTARTS   AGE   IP           NODE           NOMINATED NODE   READINESS GATES
bulletinboard-0   1/1     Running   0          10s   10.244.1.3   ds-bb-worker   <none>           <none>
bulletinboard-1   1/1     Running   0          10s   10.244.1.2   ds-bb-worker   <none>           <none>
bulletinboard-2   1/1     Running   0          10s   10.244.1.4   ds-bb-worker   <none>           <none>
```

Bekijk de logs van een specifieke server, bijvoorbeeld server 1:

```bash
kubectl logs bulletinboard-1
```

### 3.4 Persistent Volume Claim aanmaken

Maak de Persistent Volume Claim (PVC) aan voor de clientgegevens:

```bash
kubectl apply -f k8s/clients-pvc.yaml
```

### 3.5 Configuratie toepassen

Pas de configuratie toe:

```bash
kubectl apply -f k8s/config.yaml
```

### 3.6 Persistent Volume controleren

Controleer of de PVC correct is aangemaakt:

```bash
kubectl get pvc
```

Bekijk de details van de PVC:

```bash
kubectl describe pvc bulletinboard-clients-data
```

### 3.7 Clients setup uitvoeren

Start de setup-job:

```bash
kubectl apply -f k8s/clients-setup-job.yaml
```

Wacht tot de setup-job succesvol is afgerond:

```bash
kubectl wait --for=condition=complete job/bulletinboard-clients-setup --timeout=120s
```

Bekijk de logs van de setup-job:

```bash
kubectl logs job/bulletinboard-clients-setup
```

### 3.8 Clients starten

Pas de clientconfiguratie toe:

```bash
kubectl apply -f k8s/clients.yaml
```

Controleer of alle pods actief zijn:

```bash
kubectl get pods
```

Verwachte output:

```text
NAME                                  READY   STATUS    RESTARTS   AGE
bulletinboard-0                       1/1     Running   0          4m30s
bulletinboard-1                       1/1     Running   0          4m30s
bulletinboard-2                       1/1     Running   0          4m30s
bulletinboard-client-5586d997-2mptc   1/1     Running   0          9s
bulletinboard-client-5586d997-64w2n   1/1     Running   0          9s
bulletinboard-client-5586d997-6kmms   1/1     Running   0          9s
bulletinboard-client-5586d997-7bncc   1/1     Running   0          9s
bulletinboard-client-5586d997-8jf42   1/1     Running   0          9s
bulletinboard-client-5586d997-8lml8   1/1     Running   0          9s
bulletinboard-client-5586d997-8xktp   1/1     Running   0          9s
bulletinboard-client-5586d997-9f5w9   1/1     Running   0          9s
bulletinboard-client-5586d997-c8d6z   1/1     Running   0          9s
bulletinboard-client-5586d997-fcl2x   1/1     Running   0          9s
bulletinboard-client-5586d997-kpf2t   1/1     Running   0          9s
bulletinboard-client-5586d997-l6m5n   1/1     Running   0          9s
bulletinboard-client-5586d997-qjttz   1/1     Running   0          9s
bulletinboard-client-5586d997-rkwhp   1/1     Running   0          9s
bulletinboard-client-5586d997-s8zl2   1/1     Running   0          9s
bulletinboard-client-5586d997-tpdjx   1/1     Running   0          9s
bulletinboard-client-5586d997-vkl5f   1/1     Running   0          10s
bulletinboard-client-5586d997-vvk8r   1/1     Running   0          9s
bulletinboard-client-5586d997-xhctt   1/1     Running   0          9s
bulletinboard-client-5586d997-zfzmp   1/1     Running   0          9s
```

### 3.9 Clientlogs bekijken

Bekijk de logs van alle clients:

```bash
kubectl logs -l app=bulletinboard-client --prefix --tail=2
```

Bekijk de logs van één specifieke client, bijvoorbeeld client 0:

```bash
kubectl logs bulletinboard-client-0
```

Volg de logs van een client continu, bijvoorbeeld client 1:

```bash
kubectl logs -f bulletinboard-client-1
```

### 3.10 Interactieve client starten

Pas de configuratie voor de interactieve client toe:

```bash
kubectl apply -f k8s/manual.yaml
```

## 3.11 Bekijk de properties files
Via client shell:
```bash
kubectl exec -it bulletinboard-client-1 -- sh
cd /contacts
ls -la
cat bulletinboard-client-1.properties
```
Rechtstreeks:
```bash
kubectl exec bulletinboard-client-1 -- \
  cat /contacts/bulletinboard-client-1.properties
```

### 3.12 Kubernetes-cluster verwijderen

**Let op: voer deze stap pas uit wanneer je volledig klaar bent!**

Verwijder het Kind-cluster:

```bash
kind delete cluster --name ds-bb
```

---