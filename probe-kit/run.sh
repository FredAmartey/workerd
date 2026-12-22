# usage: run.sh <workerd binary>
B=$1; cd "$(dirname "$0")"; mkdir -p out
mk() { cat > out/$1-$2.capnp <<C
using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = ( services = [ (name = "w", worker = .w), (name = "internet", network = (allow = ["private","public","local"])) ] );
const w :Workerd.Worker = ( modules = [(name = "w", esModule = embed "../$1.js")], compatibilityDate = "$3", compatibilityFlags = ["nodejs_compat"$4], bindings = [(name = "SELF", service = "w")] );
C
}
for s in tcp order ip loss pg; do mk $s new 2026-12-10; done
for s in tcp order ip; do mk $s old 2024-08-01; mk $s ts 2026-12-10 ', "typescript_implemented_streams"'; done
node pgsrv.cjs >/dev/null & P="$!"; node loss.cjs > out/loss.srv & P="$P $!"; node tcp.cjs & P="$P $!"; sleep 1.5
one() { "$B" test out/$1-$2.capnp --experimental > out/$1-$2.log 2>&1; echo "exit $?" >> out/$1-$2.log; }
T=""; for x in "tcp new" "tcp old" "tcp ts"; do one $x & T="$T $!"; done; for t in $T; do wait $t; done
T=""; for x in "order new" "order old" "order ts" "ip new" "ip old" "ip ts" "pg new"; do one $x & T="$T $!"; done; for t in $T; do wait $t; done
for i in 1 2 3; do one loss new; done; sleep 1; kill $P
for f in tcp-new tcp-old tcp-ts order-new order-old order-ts ip-new ip-old ip-ts loss-new pg-new; do echo "== $f"; grep -aE ' \| |exit|FAIL|rash|atal|threw' out/$f.log | sed 's/This socket has been closed/TSHBC/g' | sort | cut -c1-260; done; echo "== loss server"; sort out/loss.srv
