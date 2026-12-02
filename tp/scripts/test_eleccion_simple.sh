#!/usr/bin/env bash
# Escenario: al arrancar gana el de mayor id (4). Cae el 4 y debe ganar el 3.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

requiere_binario

echo "== Escenario simple: gana el de mayor id; cae el líder y gana el siguiente =="
levantar lider.json 1
levantar replica.json 2
levantar replica3.json 3
levantar replica4.json 4

esperar 8 "(elección inicial)"
assert_log 4 "Gane la eleccion: me proclamo LIDER" "al arrancar, el nodo 4 (mayor id) es líder aunque el config diga que el líder es el 1"
assert_log 2 "Coordinador: el nuevo lider es 4" "el nodo 2 reconoce al 4 como líder"

marcar 1; marcar 2; marcar 3
matar 4
esperar 25 "(detección de la caída + elección)"

assert_log_desde 3 "Gane la eleccion: me proclamo LIDER" "el nodo 3 se proclama líder"
assert_log_desde 2 "Coordinador: el nuevo lider es 3" "el nodo 2 reconoce al 3 como líder"
assert_log_desde 1 "Coordinador: el nuevo lider es 3" "el nodo 1 reconoce al 3 como líder"

resumen
