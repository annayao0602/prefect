import os
from prefect import flow, task, variables

@task(log_prints=True)
def fetch_variable():
    name = variables.get("name")
    fname = name['fname']
    lname = name['lname']
    print(f"First Name: {fname}")
    return fname

@flow
def fetch_variable_flow():
    return fetch_variable()

if __name__ == "__main__":
    fetch_variable_flow()