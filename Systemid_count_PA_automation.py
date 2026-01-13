import psycopg2
import traceback
import boto3
from datetime import date

AWS_REGION = "us-east-1"
SNS_TOPIC_ARN = "arn:aws:sns:us-east-1:245792935030:us-prod-ds-pa-sns-Test"

rds_url = "odp-us-prod-postgres-db.cjyhx859wwhg.us-east-1.rds.amazonaws.com"
rds_username = "NP700000433"
rds_user_pwd = "psnlxibNhsF5t3!"
rds_db_name = "gehc_data"
rds_port = 5432

rdspg_conn_string = "host=%s user=%s password=%s dbname=%s port=%s" % (
    rds_url,
    rds_username,
    rds_user_pwd,
    rds_db_name,
    rds_port,
)

schema = "predictive_analytics"
table_name = [
    "ct_model_remote_pm_eligible_system_rule_studio",
    "mr_model_table_ib_eligible_system_rule_studio",
    "mr_model_coils_eligible_system_rule_studio",
    "onwatch_predict_ct_eligible_system_rule_studio",
    "igstw_hv_instability_eligible_system_rule_studio",
    "onwatch_predict_igs_eligible_system_rule_studio",
    "ct_pm_tubecool_heatx_eligible_system_rule_studio",
    "onwatch_predict_pet_omni_midr_eligible_system_rule_studio",
]

def create_db_connection():
    try:
        conn = psycopg2.connect(rdspg_conn_string)
        cur = conn.cursor()
        print("Connected to RDS PG database")
        return conn, cur
    except Exception as e:
        print(f"Error while connecting to RDS PG database : {str(e)}")
        traceback.print_exc()
        raise e

def compute_counts(cur, schema, table_name):
    # collect results here
    results = []

    for table in table_name:
        try:
            avg_query = f"""
                SELECT AVG(day_cnt) AS avg_last_7_days
                FROM (
                    SELECT COUNT(DISTINCT system_id) AS day_cnt
                    FROM {schema}.{table}
                    WHERE DATE(job_run_date)
                          BETWEEN CURRENT_DATE - INTERVAL '7 days'
                              AND CURRENT_DATE - INTERVAL '1 day'
                    GROUP BY DATE(job_run_date)
                ) sub;
            """

            today_query = f"""
                SELECT COUNT(DISTINCT system_id) AS today_count
                FROM {schema}.{table}
                WHERE DATE(job_run_date) = CURRENT_DATE;
            """

            cur.execute(avg_query)
            row = cur.fetchone()
            avg_last_7_days = row[0] if row and row[0] is not None else None

            cur.execute(today_query)
            row = cur.fetchone()
            today_count = row[0] if row and row[0] is not None else 0

            if avg_last_7_days is not None and avg_last_7_days != 0:
                avg_last_7_days = round(avg_last_7_days, 2)
                diff = today_count - avg_last_7_days
                pct = round((diff / avg_last_7_days) * 100, 2)
            else:
                diff = None
                pct = None

            print(f"Table_name: {schema}.{table}")
            print(f"Average count for last seven days: {avg_last_7_days}")
            print(f"Today count: {today_count}")
            print(f"Variance in b/w average and current day count: {diff}")
            print(f"Percentage variance: {pct}%\n" if pct is not None else "Percentage variance: N/A\n")

            # append to consolidated list
            results.append({
                "table": f"{schema}.{table}",
                "avg_last_7_days": avg_last_7_days,
                "today_count": today_count,
                "variance": diff,
                "pct_variance": pct
            })

        except Exception as e:
            print(f"[ERROR] Query error for {schema}.{table}: {e}\n")
            results.append({
                "table": f"{schema}.{table}",
                "error": str(e)
            })

    return results

def publish_sns(results):

    lines = []
    lines.append(f"System_id count Daily Report — {date.today().isoformat()}")
    lines.append("")
    for r in results:
        if "error" in r:
            lines.append(f"{r['table']}: ERROR — {r['error']}")
            continue
        lines.append(f"Table: {r['table']}")
        lines.append(f"  Avg last 7 days: {r['avg_last_7_days']}")
        lines.append(f"  Today count: {r['today_count']}")
        lines.append(f"  Variance (today - avg): {r['variance']}")
        lines.append(f"  % Variance: {r['pct_variance']}%" if r['pct_variance'] is not None else "  % Variance: N/A")
        lines.append("") 

    message = "\n".join(lines)

    sns = boto3.client("sns", region_name=AWS_REGION)
    response = sns.publish(
        TopicArn=SNS_TOPIC_ARN,
        Subject=f"PA Modality System_id count {date.today().isoformat()}",
        Message=message
    )
    print("SNS publish response:", response)

def main():
    conn, cur = create_db_connection()
    try:
        results = compute_counts(cur, schema, table_name)
       # publish_sns(results)
    finally:
        try:
            cur.close()
        except Exception as e:
            print(f"Failed to close cursor: {str(e)}")
        try:
            conn.close()
        except Exception as e:
            print(f"Failed to close connection:{str(e)}")

if __name__ == "__main__":
    main()
