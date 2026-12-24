#!/usr/bin/env bash
# Recreate the ten real incidents on dbt-labs/jaffle_shop_duckdb and score pipeline-doctor on them.
#
#   pip install dbt-duckdb && pip install -e .
#   bash scripts/jaffle_shop_incidents.sh [workdir]
#
# Each incident: break one seed file, run `dbt build --full-refresh`, save the artifacts
# (run_results.json, manifest.json, the .duckdb file and the console log), then restore.
# --full-refresh matters: without it dbt reloads seeds into the existing table and a
# renamed column is silently ignored.
set -euo pipefail

REPO_DIR="$(cd "$(dirname "$0")/.." && pwd)"
WORK="${1:-$REPO_DIR/.jaffle}"
export DBT_SEND_ANONYMOUS_USAGE_STATS=False

mkdir -p "$WORK"
[ -d "$WORK/jaffle_shop_duckdb" ] || git clone -q https://github.com/dbt-labs/jaffle_shop_duckdb.git "$WORK/jaffle_shop_duckdb"
cd "$WORK/jaffle_shop_duckdb"
git checkout -q -- seeds

save() {  # save <set> <name>
  local out="$WORK/$1/$2"
  mkdir -p "$out"
  dbt build --profiles-dir . --full-refresh > "$out/console.log" 2>&1 || true
  cp target/run_results.json target/manifest.json jaffle_shop.duckdb "$out/"
  git checkout -q -- seeds
  echo "  $2: $(grep -a 'Done\.' "$out/console.log" | sed 's/\x1b\[[0-9;]*m//g' | sed 's/.*Done\./Done./')"
}

# edit a CSV in place, keeping its line endings; $1 = file, $2 = python expression over L (list of lines)
edit_csv() {
  python3 - "$1" "$2" <<'PY'
import sys
path, expr = sys.argv[1], sys.argv[2]
text = open(path, newline="").read()
nl = "\r\n" if "\r\n" in text else "\n"
L = text.split(nl)
def blank(i, col):
    f = L[i].split(","); f[col] = ""; L[i] = ",".join(f)
def setcol(i, col, value):
    f = L[i].split(","); f[col] = value; L[i] = ",".join(f)
def append(rows):  # add rows at the end, before a trailing empty line if there is one
    at = len(L) - 1 if L and L[-1] == "" else len(L)
    L[at:at] = list(rows)
exec(expr)
open(path, "w", newline="").write(nl.join(L))
PY
}

rm -rf "$WORK/incidents" "$WORK/holdout"
echo "Incidents used while building the dbt support:"
save incidents 00_healthy
edit_csv seeds/raw_payments.csv 'L[0] = L[0].replace("amount", "amount_cents")';             save incidents 01_schema_change
edit_csv seeds/raw_orders.csv   'append(L[1:21])';                                            save incidents 02_duplicates
edit_csv seeds/raw_orders.csv   '[blank(i, 1) for i in range(1, 11)]';                        save incidents 03_null_keys
edit_csv seeds/raw_orders.csv   'L[:] = [l[:-8] + ",shippped" if l.endswith(",shipped") else l for l in L]'; save incidents 04_bad_values
edit_csv seeds/raw_orders.csv   'append(["100,9999,2018-04-10,placed", "101,9999,2018-04-10,placed"])'; save incidents 05_orphans

echo "Held-out incidents (created after the code was written, never tuned on):"
save holdout 00_healthy
edit_csv seeds/raw_customers.csv 'L[0] = L[0].replace("first_name", "firstname")';           save holdout h1_customer_column_renamed
edit_csv seeds/raw_customers.csv 'append(L[1:6])';                                           save holdout h2_duplicate_customers
edit_csv seeds/raw_payments.csv  '[blank(i, 0) for i in (5, 6, 7)]';                          save holdout h3_null_payment_ids
edit_csv seeds/raw_payments.csv  '[setcol(i, 2, "paypal") for i in (10, 20, 30, 40)]';        save holdout h4_new_payment_method
edit_csv seeds/raw_customers.csv 'L[:] = [l for l in L if not l.startswith("1,Michael,")]';  save holdout h5_customer_deleted

cd "$REPO_DIR"
for set in incidents holdout; do
  rm -rf "$WORK/$set-projects"
  pipeline-doctor import-dbt "$WORK/$set" --out "$WORK/$set-projects" > /dev/null
done
echo
echo "Score on the first five:";  pipeline-doctor eval --projects-root "$WORK/incidents-projects" --incidents eval/jaffle_shop_incidents.yml | python3 -c "import json,sys; r=json.load(sys.stdin); print(f\"  {r['correct']}/{r['incidents']}\")"
echo "Score on the held-out five:"; pipeline-doctor eval --projects-root "$WORK/holdout-projects" --incidents eval/jaffle_shop_holdout.yml | tee "$WORK/holdout-score.json" | python3 -c "import json,sys; r=json.load(sys.stdin); print(f\"  {r['correct']}/{r['incidents']}\")"
