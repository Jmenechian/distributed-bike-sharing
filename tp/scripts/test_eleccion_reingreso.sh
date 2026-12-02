#!/usr/bin/env bash
# Escenario: nodos que vuelven de una caída.
#  - El 4 vuelve mientras lidera el 3: por Bully, recupera el liderazgo.
#  - El 1 vuelve con un config que dice "Lider": no debe creérselo, porque hay
#    nodos con id mayor vivos (antes se proclamaba líder y había dos líderes).
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

requiere_binario

echo "== Escenario reingreso: vuelven el ex líder y el nodo con config de líder =="
levantar lider.json 1
levantar replica.json 2
levantar replica3.json 3
levantar replica4.json 4

esperar 8 "(elección inicial)"
marcar 3
matar 4
esperar 25 "(detección + elección)"
assert_log_desde 3 "Gane la eleccion: me proclamo LIDER" "el nodo 3 lidera mientras el 4 está caído"

marcar 2; marcar 3
levantar replica4.json 4
esperar 6 "(el 4 vuelve)"
assert_log 4 "Gane la eleccion: me proclamo LIDER" "el 4 vuelve y recupera el liderazgo"
assert_log_desde 3 "Coordinador: el nuevo lider es 4" "el 3 deja de ser líder y sigue al 4"
assert_log_desde 2 "Coordinador: el nuevo lider es 4" "el 2 sigue al 4"

matar 1
esperar 2
levantar lider.json 1
esperar 6 "(el 1 vuelve con config de líder)"
assert_no_log 1 "Gane la eleccion" "el 1 no se proclama líder"
assert_log 1 "Coordinador: el nuevo lider es 4" "el 1 reconoce al 4 como líder"

resumen
