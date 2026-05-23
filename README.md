# Data Pipeline Orchestrator

DAG-based ETL pipeline orchestrator with scheduling and monitoring.

## Features

- **DAG-based Execution** - Define task dependencies as directed acyclic graphs
- **Automatic Scheduling** - Cron-like scheduling for recurring pipelines
- **Task Dependencies** - Automatic dependency resolution and execution order
- **Error Handling** - Retry logic, timeout support, graceful failure handling
- **Monitoring** - Execution logs, performance metrics, visualization
- **Context Sharing** - Pass data between tasks seamlessly
- **Zero Dependencies** - Pure Python implementation

## Installation

No external dependencies required.

```bash
# Just copy the files to your project
cp orchestrator.py monitor.py your_project/
```

## Quick Start

### 1. Define Tasks

```python
from orchestrator import PipelineBuilder

def extract_data(context, source):
    # Extract data from source
    data = fetch_from_database(source)
    return {'data': data}

def transform_data(context, operation):
    # Get data from previous task
    data = context['extract']['data']
    
    # Transform
    transformed = apply_transformation(data, operation)
    return {'data': transformed}

def load_data(context, destination):
    # Get transformed data
    data = context['transform']['data']
    
    # Load to destination
    save_to_warehouse(data, destination)
    return {'loaded': len(data)}
```

### 2. Build Pipeline

```python
builder = PipelineBuilder("ETL Pipeline")

builder.add_task(
    'extract',
    'Extract Data',
    extract_data,
    source='database'
)

builder.add_task(
    'transform',
    'Transform Data',
    transform_data,
    dependencies=['extract'],
    operation='normalize'
)

builder.add_task(
    'load',
    'Load Data',
    load_data,
    dependencies=['transform'],
    destination='warehouse'
)

pipeline = builder.build()
```

### 3. Execute Pipeline

```python
results = pipeline.run()

# Check results
if all(r.status == TaskStatus.SUCCESS for r in results.values()):
    print("Pipeline completed successfully!")
```

## Task Dependencies

### Simple Linear Pipeline

```python
builder = PipelineBuilder("Linear Pipeline")

builder.add_task('task1', 'Task 1', func1)
builder.add_task('task2', 'Task 2', func2, dependencies=['task1'])
builder.add_task('task3', 'Task 3', func3, dependencies=['task2'])

# Execution order: task1 → task2 → task3
```

### Parallel Execution

```python
builder = PipelineBuilder("Parallel Pipeline")

builder.add_task('extract', 'Extract', extract_func)

# These run in parallel after extract
builder.add_task('transform_a', 'Transform A', transform_a, dependencies=['extract'])
builder.add_task('transform_b', 'Transform B', transform_b, dependencies=['extract'])

# This waits for both transforms
builder.add_task('merge', 'Merge', merge_func, dependencies=['transform_a', 'transform_b'])

# Execution: extract → (transform_a, transform_b) → merge
```

### Complex DAG

```python
builder = PipelineBuilder("Complex Pipeline")

builder.add_task('extract_db', 'Extract DB', extract_db)
builder.add_task('extract_api', 'Extract API', extract_api)

builder.add_task('clean_db', 'Clean DB', clean_db, dependencies=['extract_db'])
builder.add_task('clean_api', 'Clean API', clean_api, dependencies=['extract_api'])

builder.add_task('merge', 'Merge', merge_data, dependencies=['clean_db', 'clean_api'])
builder.add_task('validate', 'Validate', validate, dependencies=['merge'])
builder.add_task('load', 'Load', load_data, dependencies=['validate'])
```

## Context Sharing

Tasks can share data through the context:

```python
def task1(context):
    result = do_work()
    return {'output': result}  # Stored in context['task1']

def task2(context):
    # Access task1's output
    previous_output = context['task1']['output']
    
    result = process(previous_output)
    return {'output': result}
```

## Scheduling

### Schedule Pipelines

```python
from orchestrator import Scheduler

scheduler = Scheduler()

# Run every hour
scheduler.add_schedule(pipeline, '@hourly', 'Hourly ETL')

# Run daily
scheduler.add_schedule(pipeline, '@daily', 'Daily Report')

# Run weekly
scheduler.add_schedule(pipeline, '@weekly', 'Weekly Backup')

# Start scheduler
scheduler.start()
```

## Monitoring

### Execution Logs

```python
from monitor import PipelineMonitor

monitor = PipelineMonitor(output_dir='./logs')

# Execute pipeline
results = pipeline.run()

# Log execution
monitor.log_execution(pipeline, results)

# Generate report
report = monitor.generate_report(pipeline.dag.name)
print(report)
```

### Visualization

```python
from monitor import PipelineVisualizer

visualizer = PipelineVisualizer()

# Generate Mermaid diagram
mermaid = visualizer.generate_mermaid(pipeline)
print(mermaid)

# Generate HTML visualization
html = visualizer.generate_html(pipeline, results)
with open('pipeline.html', 'w') as f:
    f.write(html)
```

## Output Example

```
================================================================================
PIPELINE: ETL Pipeline
================================================================================

Execution order: extract → transform → validate → load

▶ Extract Data - RUNNING...
  Extracting data from database...
✓ Extract Data - SUCCESS (1.02s)

▶ Transform Data - RUNNING...
  Transforming data with double...
✓ Transform Data - SUCCESS (1.01s)

▶ Validate Data - RUNNING...
  Validating data...
✓ Validate Data - SUCCESS (0.50s)

▶ Load Data - RUNNING...
  Loading data to warehouse...
✓ Load Data - SUCCESS (1.03s)

================================================================================

SUMMARY:
  Total tasks: 4
  Success: 4
  Failed: 0
  Skipped: 0
  Total duration: 3.56s

================================================================================
```

## Error Handling

### Task Failure

When a task fails, dependent tasks are skipped:

```python
def failing_task(context):
    raise ValueError("Something went wrong")

builder.add_task('task1', 'Task 1', failing_task)
builder.add_task('task2', 'Task 2', some_func, dependencies=['task1'])

# Output:
# ✗ Task 1 - FAILED: Something went wrong
# ⊘ Task 2 - SKIPPED (dependencies failed)
```

### Retry Logic

```python
task = Task(
    id='retry_task',
    name='Retry Task',
    function=unstable_function,
    retry_count=3  # Retry up to 3 times
)
```

### Timeout

```python
task = Task(
    id='timeout_task',
    name='Timeout Task',
    function=long_running_function,
    timeout=300  # 5 minutes timeout
)
```

## Use Cases

### ETL Pipeline

```python
builder = PipelineBuilder("ETL Pipeline")

builder.add_task('extract', 'Extract', extract_from_source, source='database')
builder.add_task('transform', 'Transform', transform_data, dependencies=['extract'])
builder.add_task('validate', 'Validate', validate_quality, dependencies=['transform'])
builder.add_task('load', 'Load', load_to_warehouse, dependencies=['validate'])
```

### Data Quality Pipeline

```python
builder = PipelineBuilder("Data Quality")

builder.add_task('extract', 'Extract', extract_data)
builder.add_task('check_nulls', 'Check Nulls', check_nulls, dependencies=['extract'])
builder.add_task('check_duplicates', 'Check Duplicates', check_duplicates, dependencies=['extract'])
builder.add_task('check_schema', 'Check Schema', check_schema, dependencies=['extract'])
builder.add_task('report', 'Generate Report', generate_report, 
                dependencies=['check_nulls', 'check_duplicates', 'check_schema'])
```

### ML Training Pipeline

```python
builder = PipelineBuilder("ML Training")

builder.add_task('load_data', 'Load Data', load_training_data)
builder.add_task('preprocess', 'Preprocess', preprocess_data, dependencies=['load_data'])
builder.add_task('split', 'Train/Test Split', split_data, dependencies=['preprocess'])
builder.add_task('train', 'Train Model', train_model, dependencies=['split'])
builder.add_task('evaluate', 'Evaluate', evaluate_model, dependencies=['train'])
builder.add_task('deploy', 'Deploy', deploy_model, dependencies=['evaluate'])
```

## Best Practices

1. **Keep tasks atomic** - Each task should do one thing well
2. **Use meaningful names** - Clear task names help debugging
3. **Handle errors gracefully** - Return error info, don't crash
4. **Log important events** - Use print statements for visibility
5. **Test tasks independently** - Unit test each task function
6. **Monitor execution** - Track success rates and duration
7. **Use context wisely** - Share only necessary data between tasks

## Advanced Features

### Conditional Execution

```python
def conditional_task(context):
    if context.get('should_run'):
        return do_work()
    else:
        return {'skipped': True}
```

### Dynamic Task Generation

```python
def create_pipeline(config):
    builder = PipelineBuilder(config['name'])
    
    for task_config in config['tasks']:
        builder.add_task(
            task_config['id'],
            task_config['name'],
            get_function(task_config['type']),
            dependencies=task_config.get('dependencies', [])
        )
    
    return builder.build()
```

## Troubleshooting

**Cycle detected in DAG:**
- Check task dependencies for circular references
- Use `dag.validate()` to detect cycles

**Task skipped unexpectedly:**
- Check if dependencies succeeded
- Review execution logs for failure reasons

**Context data not available:**
- Ensure dependent task returns data
- Check task execution order

## License

MIT License - Free for commercial and personal use

## Built with MiMo V2.5

Powered by MiMo V2.5 - AI-powered development assistant
