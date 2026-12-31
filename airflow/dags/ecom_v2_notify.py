"""
v2: shared helper for the DAGs (not a DAG itself): sends a success or failure email.

The email goes through Amazon SNS: Airflow publishes a message to the SNS topic
ecom-pipeline-alerts-<env>, and SNS emails everyone subscribed to it (Terraform setting
alert_email). No email password is stored anywhere; the EC2's IAM role may publish.

Each DAG ends with two tasks that use it:
    email_success   runs when every task before it succeeded
    email_failure   runs as soon as one task failed (trigger_rule="one_failed")
If no topic is set (Airflow Variable ecom_v2_alerts_topic_arn is empty), the message is
only written to the task log.
"""
import boto3
from airflow.models import Variable


def send_email(subject, message):
    """Publish one message to the SNS topic, which emails it to the subscribers."""
    topic = Variable.get("ecom_v2_alerts_topic_arn", default_var="")
    region = Variable.get("aws_region", default_var="ap-southeast-2")
    print(subject)
    print(message)
    if not topic:
        print("No SNS topic set (Airflow Variable ecom_v2_alerts_topic_arn): email skipped.")
        return
    sns = boto3.client("sns", region_name=region)
    # SNS allows at most 100 characters in an email subject
    sns.publish(TopicArn=topic, Subject=subject[:100], Message=message)
    print("Email sent through SNS topic " + topic)


def run_summary(context):
    """A few lines about this DAG run: which DAG, which run, its settings, every task's state."""
    dag_run = context["dag_run"]
    lines = []
    lines.append("DAG:      " + dag_run.dag_id)
    lines.append("Run:      " + dag_run.run_id)
    lines.append("Settings: " + str(dag_run.conf or context["params"]))
    lines.append("")
    lines.append("Tasks:")
    for ti in dag_run.get_task_instances():
        name = ti.task_id
        if ti.map_index >= 0:
            name = name + "[" + str(ti.map_index) + "]"
        state = ti.state
        if state is None or state == "scheduled":
            state = "not run"
        if ti.task_id in ("email_success", "email_failure", "end"):
            continue                    # these run after the email, so they are left out
        lines.append("  " + name.ljust(28) + " " + str(state))
    return "\n".join(lines)


def email_success(**context):
    """Task callable: every task before this one succeeded."""
    dag_id = context["dag_run"].dag_id
    send_email("[ecom v2] SUCCESS: " + dag_id, "The run finished successfully.\n\n" + run_summary(context))


def email_failure(**context):
    """Task callable: at least one task failed. Lists the failed tasks first."""
    dag_run = context["dag_run"]
    failed = []
    for ti in dag_run.get_task_instances(state="failed"):
        failed.append(ti.task_id)
    message = "Failed task(s): " + ", ".join(failed) + "\n"
    message = message + "Open Airflow, click the red task, then Logs to see why.\n\n"
    send_email("[ecom v2] FAILED: " + dag_run.dag_id, message + run_summary(context))
