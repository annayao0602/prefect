from prefect import flow, task

@task(log_prints=True)
def sum_item(item):
    sum = item + 5
    print(sum)
    return(sum)

@task(log_prints=True)
def process_item(item):
    # Process each item
    product = 5 * item
    print(f"Processed {product}")
    return f"Processed {product}"

@flow
def parallel_workflow():
    items = range(1,101) 
    # Or [1, 2, 3, 4, 5]  
    # Could be hundreds or thousands
    
    # launch all tasks in parallel w/ .map()
    results = process_item.map(items)
    return results

if __name__ == "__main__":
    parallel_workflow()