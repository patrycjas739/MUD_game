# MUD-UDP – Gra MUD nad protokołem UDP

Wieloosobowa gra tekstowa typu MUD (Multi-User Dungeon) w architekturze klient–serwer napisana w Javie. Komunikacja odbywa się wyłącznie po **UDP** (JSON w **UTF-8**, maksymalny ładunek **1200 bajtów**), z własną warstwą niezawodności (`seq`, `ACK`, retransmisje, deduplikacja, wersjonowanie stanu) oraz mechanizmem heartbeat (`PING`/`PONG` i obsługa timeoutów).

## Świat gry
Mapa wczytywana jest z pliku `data/world.json` i zawiera 4 połączone lokacje (`rynek`, `karczma`, `brama`, `las`) z wyjściami (`polnoc`, `poludnie`, `wschod`, `zachod`).

## Kompilacja i uruchamianie

Kompilacja z głównego katalogu projektu:
```bash
javac -encoding UTF-8 -d out src/*.java