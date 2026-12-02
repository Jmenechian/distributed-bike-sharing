#!/usr/bin/env bash
# Escenario: cae el líder 4, gana el 3; luego cae el 3 y debe re-elegirse al 2.
# Valida que el monitoreo se reconfigura tras cada elección.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

requiere_binario

echo "== Escenario cascada: cae el líder, luego el nuevo líder =="
levantar lider.json 1
levantar replica.json 2
levantar replica3.json 3
levantar replica4.json 4

esperar 8 "(elección inicial)"

marcar 3
matar 4
esperar 25 "(detección + 1ra elección)"
assert_log_desde 3 "Gane la eleccion: me proclamo LIDER" "el nodo 3 gana tras caer el 4"

marcar 1; marcar 2
matar 3
esperar 25 "(detección del nuevo líder caído + 2da elección)"
assert_log_desde 2 "Gane la eleccion: me proclamo LIDER" "el nodo 2 gana tras caer el 3"
assert_log_desde 1 "Coordinador: el nuevo lider es 2" "el nodo 1 reconoce al 2 como líder"

resumen
