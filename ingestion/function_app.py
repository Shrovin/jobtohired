import logging

import azure.functions as func

from ingest import run

app = func.FunctionApp()


# Runs every 6 hours (times are in UTC): 00:00, 06:00, 12:00, 18:00
@app.timer_trigger(schedule="0 0 */6 * * *", arg_name="timer", run_on_startup=False)
def ingest_survey(timer: func.TimerRequest) -> None:
    responses, path = run()
    logging.info("Ingested %s responses to bronze: %s", responses, path)