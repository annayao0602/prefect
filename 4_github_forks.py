from prefect import flow, task
import httpx

@task(log_prints=True)
def get_forks(repo: str):
    url = f"https://api.github.com/repos/{repo}"
    count = httpx.get(url).json()["forks_count"]
    print(f"{repo} has {count} forks!")

@flow(name="GitHub Forks")
def github_forks(repos: list[str]):
    for repo in repos:
        get_forks(repo)

# run the flow!
if __name__ == "__main__":
    github_forks([
        "PrefectHQ/Prefect",
        "nmagee/fastapi-demo",
        "apache/spark",
        "apache/kafka",
        "apache/pulsar",
        "uvasds-systems/ds3022-data-project-1",
    ])