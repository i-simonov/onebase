#!/usr/bin/env bash
# Сквозная проверка обмена на имитации Kaspi (SQLite, ~30 с). В сеть не ходит.
#   ONEBASE=/путь/к/onebase bash tests/kaspi/run.sh
set -euo pipefail
OB=${ONEBASE:-onebase}; SRC=$(cd "$(dirname "$0")/../.." && pwd); W=$(mktemp -d)
cp -r "$SRC" "$W/p"; cp -r "$SRC/tests/kaspi/overlay/." "$W/p/"; cd "$W/p"
# Расписания и паузы ускорены только в копии.
sed -i 's/^enabled: .*/enabled: true/; s/^schedule: .*/schedule: "@every 1s"/' scheduled/КОД_ПоставитьВОчередь.yaml scheduled/Каспи_ЗагрузитьЗаказы.yaml
sed -i 's/ДобавитьМинут(/ДобавитьСекунд(/; s/Минут = \(5\|30\|120\);/Минут = 1;/' src/КОД_Ядро.module.os
printf '\nqueue:\n  poll_interval_sec: 1\n' >> config/app.yaml
B="--project . --sqlite $W/b.db"; run(){ "$OB" procrun $B --proc "$@" >/dev/null; }
"$OB" migrate $B >/dev/null; run ЗаполнитьТестовуюБазу --set Очистить=true; run Настройка_Теста
"$OB" settings set net.enabled вкл --sqlite "$W/b.db" >/dev/null
python3 tests/kaspi/kaspi.py 2>"$W/mock.log" & M=$!
"$OB" run --project . --sqlite "$W/b.db" --port 9912 >"$W/srv.log" 2>&1 & S=$!
trap 'kill $M $S 2>/dev/null || true' EXIT
sleep 13
ctl(){ curl -s "localhost:9911/ctl?$1" >/dev/null; }
run Действие --set Что=sku                       # сопоставили неизвестный артикул
run КОД_ПовторитьСообщение --set "Идентификатор=KASPI:order:b2=:APPROVED_BY_BANK"
run Действие --set Что=посторонний               # заказ не из Kaspi
ctl 'id=b1%3D&status=CANCELLED&state=ARCHIVE'    # отмена на стороне Kaspi
ctl down=1; run Действие --set Что=отмена; sleep 3; ctl down=0; sleep 6
curl -s localhost:9911/log > "$W/posts.json"
python3 - "$W/b.db" "$W/posts.json" <<'P'
import sqlite3,json,sys
c=sqlite3.connect(sys.argv[1]); q=lambda s:c.execute(s).fetchall()
d={k.split("№ ")[1]:(s,p) for k,s,p in q("select комментарий,статус,posted from заказпокупателя where комментарий like 'Kaspi%'")}
assert d=={"1001":("Отменён",0),"1002":("ВРаботе",1),"1003":("Отменён",0)},d
posts=[p[0] for p in json.load(open(sys.argv[2]))]
assert sum(p["code"]=="1001" for p in posts)==1,"после потерянного ответа статус отправлен повторно"
assert {p["code"] for p in posts}=={"1001","1002","1003"},posts
assert all(p.get("cancellationReason") for p in posts if p["status"]=="CANCELLED")
assert {r[0] for r in q('select состояние from "инфо_код_исходящиесообщения"')}=={"Выполнено"}
assert q('select count(*) from "инфо_код_изменения"')==[(0,)]
e=q("select идентификатор,попыток from \"инфо_код_входящиесообщения\" where состояние<>'Выполнено'")
assert [(a,int(b)) for a,b in e]==[("KASPI:reserve:b3=",5)],e
print("OK: загрузка, резерв, потерянный ответ, сбой 503, ручной повтор, отмены в обе стороны")
P
