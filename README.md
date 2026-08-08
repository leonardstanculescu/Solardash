# SolarDash — imagine instalabilă pentru Raspberry Pi

Acest pachet transformă `solardash_appBT1wifi.py` într-o aplicație tip
"appliance", exact ca Volumio sau Solar-Assistant: boot → hotspot WiFi
"solardash" → deschizi `http://192.168.1.1:5000` din telefon → alegi
rețeaua de acasă → gata.

Aplicația ta deja are toată logica de AP/provisioning încorporată
(`wifi_startup_init()`), deci nu am modificat codul — doar l-am împachetat.

Există **două moduri** de a-l instala. Alege unul, în funcție de ce vrei.

---

## Varianta A — instalare rapidă (5 minute, pe Pi-ul tău acum)

Cea mai rapidă cale către un rezultat funcțional, azi:

1. Flash-uiește **Raspberry Pi OS Lite (64-bit, Bookworm)** pe cardul SD
   cu Raspberry Pi Imager (din "Edit Settings" activează SSH + userul
   `pi` + parola).
2. Bagă cardul în Pi, pornește-l, conectează-te prin SSH.
3. Copiază acest folder (`solardash-image/`) pe Pi (`scp -r` sau `git clone`
   dacă îl pui pe GitHub).
4. Rulează:
   ```bash
   cd solardash-image
   sudo bash install.sh
   sudo reboot
   ```
5. După repornire: dacă Pi-ul nu găsește nicio rețea cunoscută, pornește
   automat hotspot-ul **"solardash"** (fără parolă). Te conectezi la el
   din telefon și deschizi `http://192.168.1.1:5000`.

Asta rulează exact codul tău, ca serviciu systemd (`solardash.service`),
pornit automat la fiecare boot, cu restart automat dacă pică.

---

## Varianta B — imagine `.img` reală, ca Volumio (flash & boot)

Asta produce un fișier `.img.xz` propriu-zis, pe care îl tragi cu
Raspberry Pi Imager / balenaEtcher pe orice card SD, exact ca la Volumio.
Se construiește automat, gratuit, prin **GitHub Actions** (folosind
`pi-gen`, tool-ul oficial cu care Raspberry Pi Foundation însăși
construiește Raspberry Pi OS).

Pași:

1. Creează un repo nou pe GitHub și încarcă tot conținutul acestui folder
   (inclusiv `.github/workflows/build-image.yml`).
2. În GitHub → tab **Actions** → selectează workflow-ul
   **"Build SolarDash Raspberry Pi Image"** → **Run workflow**.
3. Așteaptă ~40-60 minute (build-ul unei imagini Pi durează).
4. Din pagina rulării, la secțiunea **Artifacts**, descarci
   `solardash-raspios-image` → conține `solardash-<data>.img.xz`.
5. Dezarhivezi și flash-uiești `.img`-ul cu Raspberry Pi Imager
   ("Use custom image") sau balenaEtcher.
6. Bagi cardul în Pi, pornești — hotspot-ul "solardash" apare automat.

Utilizator implicit pe imagine: `pi` / parolă `solardash` (schimb-o după
primul login, SSH e activat implicit).

> De ce prin GitHub Actions și nu direct aici? Construirea unei imagini
> Raspberry Pi reale necesită montare de loop devices, chroot cu
> privilegii root și acces la arhivele Debian/Raspberry Pi OS — lucruri
> pe care un mediu de chat izolat nu le poate face. GitHub Actions îți
> oferă gratuit exact infrastructura necesară (e și modul în care multe
> proiecte de tip "appliance" își construiesc imaginile).

---

## Ce e inclus

```
solardash-image/
├── install.sh                          # instalator rapid (Varianta A)
├── files/
│   ├── solardash_app.py                # aplicația ta, neschimbată
│   └── solardash.service               # unitate systemd (autostart, restart)
├── pi-gen-stage/                       # stage custom pi-gen (Varianta B)
│   └── 00-install-solardash/
│       ├── 00-packages                 # pachete apt necesare
│       ├── 01-run-chroot.sh            # instalare în timpul build-ului imaginii
│       └── files/                      # copie a aplicației + serviciului
└── .github/workflows/build-image.yml   # pipeline-ul care produce .img.xz
```

## Dependențe instalate (ambele variante)

- `python3-venv`, `flask`, `pyserial`, `bleak` (Bluetooth LE pentru BMS),
  `paho-mqtt` (opțional, Home Assistant)
- `network-manager` (nmcli) — pentru hotspot-ul de provisioning WiFi
- `bluetooth`, `bluez` — pentru conexiunea BLE la BMS
- Serviciul rulează ca `root` (necesar pentru acces la `/dev/ttyUSB*`,
  `nmcli`, `timedatectl`)

## Comenzi utile după instalare

```bash
sudo systemctl status solardash     # stare serviciu
sudo journalctl -u solardash -f     # loguri live
sudo systemctl restart solardash    # repornire manuală
```

## Observație despre porturile seriale

Codul folosește `/dev/ttyUSB0` (invertor) și `/dev/ttyUSB1` (BMS) — fixe.
Dacă adaptoarele USB-RS485/RS232 se pot inversa la reconectare, ia în
calcul reguli `udev` cu `by-id` pentru a fixa denumirile permanent
(pot să ți le fac dacă îmi spui ID-urile `lsusb`/`udevadm`).
