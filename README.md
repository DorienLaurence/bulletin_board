## Opmerking

We hebben  geprobeerd replicatie toe te voegen, maar dit is niet volledig gelukt.
Onze poging staat op een aparte branch: `feature/replication`

Meer informatie staat op de README van die branch.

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
  -e PARTITIONS=3 \
  -e REGISTRY_PORT=1099 \
  -e EXPORT_PORT=2099 \
  -e DATA_DIR=/app/data \
  -v p0-data:/app/data \
  bulletinboard:1.0
```

Doe hetzelfde voor p1 en p2:

```bash
docker run -d \
  --name p1 \
  --network bbnet \
  -e ROLE=server \
  -e PARTITION=1 \
  -e PARTITIONS=3 \
  -e REGISTRY_PORT=1099 \
  -e EXPORT_PORT=2099 \
  -e DATA_DIR=/app/data \
  -v p1-data:/app/data \
  bulletinboard:1.0
```

```bash
docker run -d \
  --name p2 \
  --network bbnet \
  -e ROLE=server \
  -e PARTITION=2 \
  -e PARTITIONS=3 \
  -e REGISTRY_PORT=1099 \
  -e EXPORT_PORT=2099 \
  -e DATA_DIR=/app/data \
  -v p2-data:/app/data \
  bulletinboard:1.0
```

**Stap 3: Start een interactieve client.**

Een client Bob:
```bash
docker run --rm -it \
 --network bbnet \
 -v "$(pwd)/demo-kanalen/Bob:/contacts:ro" \
 -v bb-client-bob:/client-state \
 -e ROLE=client \
 -e MODE=manual \
 -e SERVERS=p0:1099,p1:1099,p2:1099  \
 -e CONTACTS_DIR=/contacts \
 -e CLIENT_STATE_DIR=/client-state \
 -e CLIENT_NAME=Bob \
 bulletinboard:1.0
```

En een client Alice:
```bash
docker run --rm -it \
 --network bbnet \
 -v "$(pwd)/demo-kanalen/Alice:/contacts:ro" \
 -v bb-client-alice:/client-state \
 -e ROLE=client \
 -e MODE=manual \
 -e SERVERS=p0:1099,p1:1099,p2:1099  \
 -e CONTACTS_DIR=/contacts \
 -e CLIENT_STATE_DIR=/client-state \
 -e CLIENT_NAME=Alice \
 bulletinboard:1.0
```

**Stap 4: Start een automatische client.**

```bash
docker run --rm \
 --network bbnet \
 -v "$(pwd)/demo-kanalen/Alice:/contacts:ro" \
 -v bb-client-alice:/client-state \
 -e ROLE=client \
 -e MODE=auto \
 -e SERVERS=p0:1099,p1:1099,p2:1099  \
 -e CONTACTS_DIR=/contacts \
 -e CLIENT_STATE_DIR=/client-state \
 -e CLIENT_NAME=Alice \
 bulletinboard:1.0
```

**Stap 5: Start een automatische read client.**

```bash
docker run --rm \
 --network bbnet \
 -v "$(pwd)/demo-kanalen/Bob:/contacts:ro" \
 -v bb-client-bob:/client-state \
 -e ROLE=client \
 -e MODE=read \
 -e SERVERS=p0:1099,p1:1099,p2:1099  \
 -e CONTACTS_DIR=/contacts \
 -e CLIENT_STATE_DIR=/client-state \
 -e CLIENT_NAME=Bob \
 bulletinboard:1.0
```

**Stap 6: Start een automatische send client.**

```bash
docker run --rm \
 --network bbnet \
 -v "$(pwd)/demo-kanalen/Alice:/contacts:ro" \
 -v bb-client-alice:/client-state \
 -e ROLE=client \
 -e MODE=send \
 -e SERVERS=p0:1099,p1:1099,p2:1099  \
 -e CONTACTS_DIR=/contacts \
 -e CLIENT_STATE_DIR=/client-state \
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

### Een manuele client starten

Om een willekeurige manuele client te starten moet eerst een setup gebeuren voor de contacten.
Dit doe je met:

```bash
MANUAL_CLIENT=<naam> \
CLIENT_NAMES=<contact_naam1>,<contact_naam2>, <...> \
docker compose run --rm manual-setup
```

Vul de naam van de client en een lijst met namen van clients waarmee contact gelegd wordt in.
Zorg dat de clients in deze lijst reeds bestaan.

Hierna kan de manuele client opgesteld worden.

```bash
CLIENT_NAME=David \
docker compose run --rm manual
```

LET OP: een client laadt slechts een keer zijn contacten in. Herstart een client als je een nieuw contact toegevoegd hebt.

Er zijn twee vooraf gedefinieerde clients: Alice en Bob. LET OP: voor eerst de setup uit!

Start alice:
```bash
docker compose run --rm alice
```

Start Bob:
```bash
docker compose run --rm bob
```




Hieronder een voorbeeld voor een client David die contact wilt met de auto client 5 en 10:

```bash
MANUAL_CLIENT=David \
CLIENT_NAMES=bulletinboard-client-5,bulletinboard-client-10 \
docker compose run --rm manual-setup

CONTACTS_PATH=./demo-kanalen/David \
STATE_PATH=./client-state/David \
docker compose run --rm \
  -e CLIENT_NAME=David \
  manual
```

### Docker Compose stoppen

Stop alle Compose-containers (clients en servers):

```bash
docker compose down
```
### Docker Compose stoppen + alle volumes verwijderen

Stop alle Compose-containers (clients en servers) + verwijder alle volumes:

```bash
docker compose down --volumes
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
kubectl apply -f k8s/clients-state-pvc.yaml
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

Een manuale client heeft ook eerst een setup nodig om contact te leggen met bestaande clients.
```bash
export MANUAL_CLIENT=<naam>
export CLIENT_NAMES="<contact_naam1>,<contact_naam2>, <...>"

kubectl delete job bulletinboard-manual-setup --ignore-not-found

envsubst < k8s/manual-setup-job.yaml | kubectl apply -f -

kubectl wait --for=condition=complete job/bulletinboard-manual-setup --timeout=120s
```

Geef een client naam mee door <naam> te veranderen:

```bash
sed 's/name: manual/name: <naam>/' k8s/manual.yaml | kubectl apply -f -

kubectl attach -it <naam> -c client
```


Een voorbeeld voor een client David die contact wilt met auto client 5 en 10:
```bash
export MANUAL_CLIENT=david
export CLIENT_NAMES="bulletinboard-client-5,bulletinboard-client-10"

kubectl delete job bulletinboard-manual-setup --ignore-not-found

envsubst < k8s/manual-setup-job.yaml | kubectl apply -f -

kubectl wait --for=condition=complete job/bulletinboard-manual-setup --timeout=120s


sed 's/name: manual/name: david/' k8s/manual.yaml | kubectl apply -f -

kubectl attach -it david -c client
```

## 3.11 Bekijk de properties files
Via client shell:
```bash
kubectl exec -it bulletinboard-client-1 -- sh
cd /contacts
ls -la
cat bulletinboard-client-0.properties
```
Rechtstreeks:
```bash
kubectl exec bulletinboard-client-1 -- \
  cat /contacts/bulletinboard-client-0.properties
```

## 3.12 Bekijk de state files
Via client shell:
```bash
kubectl exec -it bulletinboard-client-1 -- sh
cd /contacts/.state
ls -la
cat bulletinboard-client-0.properties
```
Rechtstreeks:
```bash
kubectl exec bulletinboard-client-1 -- \
  cat /contacts/.state/bulletinboard-client-0.properties
```


### 3.13 Kubernetes-cluster verwijderen

**Let op: voer deze stap pas uit wanneer je volledig klaar bent!**

Verwijder het Kind-cluster:

```bash
kind delete cluster --name ds-bb
```

---