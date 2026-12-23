import os
import time
from datetime import datetime, timedelta, timezone
import requests
import snowflake.connector

SHOP_DOMAIN = (
    os.environ["SHOPIFY_DOMAIN"]
    .strip()
    .removeprefix("https://")
    .removeprefix("http://")
    .rstrip("/")
)
SHOPIFY_CLIENT_ID = os.environ["SHOPIFY_CLIENT_ID"].strip()
SHOPIFY_CLIENT_SECRET = os.environ["SHOPIFY_CLIENT_SECRET"].strip()
GRAPHQL_URL = f"https://{SHOP_DOMAIN}/admin/api/2025-10/graphql.json"


def get_shopify_token() -> str:
  resp = requests.post(
      f"https://{SHOP_DOMAIN}/admin/oauth/access_token",
      headers={"Content-Type": "application/x-www-form-urlencoded"},
      data={
          "grant_type": "client_credentials",
          "client_id": SHOPIFY_CLIENT_ID,
          "client_secret": SHOPIFY_CLIENT_SECRET,
      },
      timeout=360,
  )
  if resp.status_code != 200:
    raise RuntimeError(f"Shopify token HTTP {resp.status_code}: {resp.text}")
  return resp.json()["access_token"]


HEADERS = {
    "X-Shopify-Access-Token": get_shopify_token(),
    "Content-Type": "application/json",
}


# Look back 14 days to capture new orders + TryNow trial completions
lookback_date = (datetime.now(timezone.utc) - timedelta(days=500)).strftime(
    "%Y-%m-%dT%H:%M:%SZ"
)

BULK_MUTATION = f"""
mutation {{
  bulkOperationRunQuery(
    query: \"\"\"
    {{
      orders(query: "updated_at:>={lookback_date}") {{
        edges {{
          node {{
            id
            name
            createdAt
            updatedAt
            displayFinancialStatus
            tags
            lineItems {{
              edges {{
                node {{
                  id
                  sku
                  quantity
                  originalUnitPriceSet {{
                    shopMoney {{
                      amount
                    }}
                  }}
                  sellingPlan {{
                    sellingPlanId
                    name
                  }}
                }}
              }}
            }}
          }}
        }}
      }}
    }}
    \"\"\"
  ) {{
    bulkOperation {{
      id
      status
    }}
    userErrors {{
      field
      message
    }}
  }}
}}
"""

POLL_QUERY = """
{
  currentBulkOperation {
    id
    status
    url
    errorCode
  }
}
"""

MERGE_SQL = """
MERGE INTO SHOPIFY_DATA.ANALYTICS.DIM_TRYNOW_LINE_ITEMS AS target
USING (
    WITH raw_latest AS (
        SELECT raw_data
        FROM SHOPIFY_DATA.RAW.BULK_ORDERS_RAW
        QUALIFY ROW_NUMBER() OVER (PARTITION BY raw_data:id::STRING ORDER BY loaded_at DESC) = 1
    ),
    orders AS (
        SELECT
            raw_data:id::STRING AS order_id,
            raw_data:name::STRING AS order_number,
            raw_data:createdAt::TIMESTAMP_NTZ AS order_created_at,
            raw_data:updatedAt::TIMESTAMP_NTZ AS order_updated_at,
            raw_data:displayFinancialStatus::STRING AS financial_status,
            ARRAY_CONTAINS('TryNowCompleted'::VARIANT, raw_data:tags) AS is_trynow_completed
        FROM raw_latest
        WHERE raw_data:id::STRING LIKE 'gid://shopify/Order/%'
    ),
    line_items AS (
        SELECT
            raw_data:id::STRING AS line_item_id,
            raw_data:__parentId::STRING AS order_id,
            raw_data:sku::STRING AS sku,
            raw_data:quantity::INT AS quantity,
            raw_data:originalUnitPriceSet:shopMoney:amount::FLOAT AS unit_price,
            raw_data:sellingPlan:sellingPlanId::STRING AS selling_plan_id,
            raw_data:sellingPlan:name::STRING AS selling_plan_name
        FROM raw_latest
        WHERE raw_data:id::STRING LIKE 'gid://shopify/LineItem/%'
    )
    SELECT
        li.line_item_id,
        li.order_id,
        o.order_number,
        o.order_created_at,
        o.order_updated_at,
        o.financial_status,
        o.is_trynow_completed,
        li.sku,
        li.quantity,
        li.unit_price,
        li.selling_plan_id,
        li.selling_plan_name,
        COALESCE(li.selling_plan_name ILIKE '%Try%', FALSE) AS is_trynow_item
    FROM line_items li
    JOIN orders o ON li.order_id = o.order_id
) AS src
ON target.line_item_id = src.line_item_id
WHEN MATCHED THEN UPDATE SET
    target.order_updated_at = src.order_updated_at,
    target.financial_status = src.financial_status,
    target.is_trynow_completed = src.is_trynow_completed,
    target.quantity = src.quantity
WHEN NOT MATCHED THEN INSERT (
    line_item_id, order_id, order_number, order_created_at, order_updated_at,
    financial_status, is_trynow_completed, sku, quantity, unit_price,
    selling_plan_id, selling_plan_name, is_trynow_item
) VALUES (
    src.line_item_id, src.order_id, src.order_number, src.order_created_at, src.order_updated_at,
    src.financial_status, src.is_trynow_completed, src.sku, src.quantity, src.unit_price,
    src.selling_plan_id, src.selling_plan_name, src.is_trynow_item
);
"""


def run_pipeline():
  diag_query = """
  {
    currentAppInstallation {
      accessScopes {
        handle
      }
    }
    orders(first: 1) {
      edges {
        node {
          id
          name
          lineItems(first: 1) {
            edges {
              node {
                id
                sellingPlan {
                  sellingPlanId
                  name
                }
              }
            }
          }
        }
      }
    }
  }
  """
  diag_res = requests.post(
      GRAPHQL_URL, json={"query": diag_query}, headers=HEADERS, timeout=360
  ).json()
  print("Diagnostic check:", diag_res)
  # 1. Trigger Shopify Bulk Query
  resp = requests.post(
      GRAPHQL_URL, json={"query": BULK_MUTATION}, headers=HEADERS, timeout=360
  )
  if resp.status_code != 200:
    raise RuntimeError(
        f"Shopify HTTP {resp.status_code} starting bulk op: {resp.text}"
    )

  res = resp.json()
  if res.get("errors") or not res.get("data"):
    raise RuntimeError(f"Shopify GraphQL error starting bulk op: {res}")

  bulk_result = res["data"].get("bulkOperationRunQuery")
  if bulk_result is None:
    raise RuntimeError(f"bulkOperationRunQuery returned null: {res}")

  errors = bulk_result.get("userErrors", [])
  if errors:
    raise RuntimeError(f"Shopify GraphQL Error: {errors}")
  # 2. Poll until COMPLETED
  while True:
    poll_resp = requests.post(
        GRAPHQL_URL, json={"query": POLL_QUERY}, headers=HEADERS, timeout=360
    )
    if poll_resp.status_code != 200:
      raise RuntimeError(
          f"Shopify HTTP {poll_resp.status_code} while polling:"
          f" {poll_resp.text}"
      )

    poll_res = poll_resp.json()
    if "data" not in poll_res or poll_res["data"] is None:
      raise RuntimeError(f"Shopify GraphQL error while polling: {poll_res}")

    op = poll_res["data"]["currentBulkOperation"]
    if op is None:
      raise RuntimeError("No active or recent bulk operation found.")

    if op["status"] == "COMPLETED":
      download_url = op["url"]
      break
    elif op["status"] in ("FAILED", "CANCELED", "EXPIRED"):
      raise RuntimeError(f"Bulk operation failed: {op}")
    time.sleep(10)

  if not download_url:
    print("No updated orders found in window.")
    return

  # 3. Download JSONL locally
  local_file = "/tmp/shopify_orders.jsonl"
  with open(local_file, "wb") as f:
    f.write(requests.get(download_url, timeout=360).content)

  # 4. Load into Snowflake & Merge
  conn = snowflake.connector.connect(
      user=os.environ["SNOWFLAKE_USER"],
      password=os.environ["SNOWFLAKE_PASSWORD"],
      account=os.environ["SNOWFLAKE_ACCOUNT"],
      warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
      database="SHOPIFY_DATA",
      schema="RAW",
  )
  cur = None
  try:
    cur = conn.cursor()
    cur.execute("TRUNCATE TABLE SHOPIFY_DATA.RAW.BULK_ORDERS_RAW")
    cur.execute(
        f"PUT file://{local_file} @SHOPIFY_DATA.RAW.STAGE_ORDERS OVERWRITE=TRUE"
    )
    cur.execute("""
            COPY INTO SHOPIFY_DATA.RAW.BULK_ORDERS_RAW (raw_data)
            FROM @SHOPIFY_DATA.RAW.STAGE_ORDERS
            FILE_FORMAT = (TYPE = 'JSON')
        """)
    cur.execute(MERGE_SQL)
    print("TryNow reference table successfully updated.")
  finally:
    if cur is not None:
      cur.close()
    conn.close()


if __name__ == "__main__":
  run_pipeline()
