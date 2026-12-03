# Protokół MUD-UDP (UTF-8, JSON, max 1200 B)

## Transport i limit
- Protokół działa wyłącznie nad **UDP** (UTF-8).
- Maksymalny ładunek datagramu: **1200 bajtów** (poniżej MTU 1500 B).
- Niepoprawny JSON, przekroczenie limitu lub nieznany typ wiadomości skutkuje odesłaniem `ERR` bez zatrzymywania serwera.

## Typy wiadomości
1. **JOIN** (klient -> serwer, niezawodna):
   `{"type":"JOIN","seq":1,"nick":"Ala"}`
   Odpowiedź serwera: `OK` (z opisem lokacji startowej i stanem) albo `ERR` (np. zajęty nick).
2. **LEAVE** (klient -> serwer, niezawodna):
   `{"type":"LEAVE","seq":2}`
   Serwer odsyła `ACK` oraz rozsyła `EVENT` o wyjściu gracza do pozostałych w lokacji.
3. **LOOK** (klient -> serwer):
   `{"type":"LOOK","seq":3}`
   Serwer odsyła `ACK` oraz `STATE` (opis lokacji, wyjścia, obecni gracze, `stateVersion`).
4. **MOVE** (klient -> serwer, niezawodna):
   `{"type":"MOVE","seq":4,"dir":"polnoc"}`
   Przy poprawnym wyjściu: `ACK`, nowy `STATE` dla gracza oraz `EVENT` dla starej i nowej lokacji. Przy złym kierunku: `ERR` (gracz zostaje w miejscu).
5. **SAY** (klient -> serwer, niezawodna):
   `{"type":"SAY","seq":5,"text":"Cześć!"}`
   Serwer odsyła `ACK` oraz rozsyła `CHAT` do wszystkich w lokacji (w tym nadawcy).
6. **PING** (klient -> serwer, co 5 s) / **PONG** (serwer -> klient):
   `{"type":"PING","seq":6}` -> `{"type":"PONG","ack":6}`
7. **ACK** (odbiornik -> nadawca):
   `{"type":"ACK","ack":4}`
8. **STATE / EVENT / CHAT / ERR** (serwer -> klient):
   - `STATE`: zawiera `roomId`, `stateVersion`, `name`, `description`, `exits`, `players`. Klient odrzuca `STATE` ze starszym `stateVersion` niż już zastosowany.
   - `EVENT`: komunikat systemowy o wejściu/wyjściu/ruchu/timeoutcie gracza.
   - `CHAT`: `{"type":"CHAT","eventId":"...","from":"Ala","text":"Cześć!"}` – deduplikacja po `eventId`.
   - `ERR`: `{"type":"ERR","ack":1,"message":"Nick zajęty"}`