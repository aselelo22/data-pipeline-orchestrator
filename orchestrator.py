"""
Data Pipeline Orchestrator - DAG-based ETL with scheduling
"""
import json
import time
from typing import List, Dict, Callable, Optional, Any
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from pathlib import Path
import threading
import queue


class TaskStatus(Enum):
    """Task execution status"""
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"


@dataclass
class TaskResult:
    """Result of task execution"""
    task_id: str
    status: TaskStatus
    start_time: datetime
    end_time: Optional[datetime] = None
    output: Any = None
    error: Optional[str] = None
    
    @property
    def duration(self) -> float:
        """Get execution duration in seconds"""
        if self.end_time:
            return (self.end_time - self.start_time).total_seconds()
        return 0.0


@dataclass
class Task:
    """Pipeline task definition"""
    id: str
    name: str
    function: Callable
    dependencies: List[str] = field(default_factory=list)
    retry_count: int = 0
    timeout: Optional[int] = None
    params: Dict = field(default_factory=dict)
    
    def execute(self, context: Dict) -> TaskResult:
        """Execute the task"""
        result = TaskResult(
            task_id=self.id,
            status=TaskStatus.RUNNING,
            start_time=datetime.now()
        )
        
        try:
            # Execute function with context
            output = self.function(context, **self.params)
            
            result.status = TaskStatus.SUCCESS
            result.output = output
            result.end_time = datetime.now()
            
        except Exception as e:
            result.status = TaskStatus.FAILED
            result.error = str(e)
            result.end_time = datetime.now()
        
        return result


class DAG:
    """Directed Acyclic Graph for task dependencies"""
    
    def __init__(self, name: str):
        self.name = name
        self.tasks: Dict[str, Task] = {}
        self.edges: Dict[str, List[str]] = {}
    
    def add_task(self, task: Task):
        """Add task to DAG"""
        self.tasks[task.id] = task
        self.edges[task.id] = task.dependencies
    
    def get_execution_order(self) -> List[str]:
        """Get topological sort of tasks"""
        # Kahn's algorithm for topological sort
        in_degree = {task_id: 0 for task_id in self.tasks}
        
        for task_id, deps in self.edges.items():
            for dep in deps:
                in_degree[task_id] += 1
        
        queue_tasks = [task_id for task_id, degree in in_degree.items() if degree == 0]
        result = []
        
        while queue_tasks:
            task_id = queue_tasks.pop(0)
            result.append(task_id)
            
            # Reduce in-degree for dependent tasks
            for other_id, deps in self.edges.items():
                if task_id in deps:
                    in_degree[other_id] -= 1
                    if in_degree[other_id] == 0:
                        queue_tasks.append(other_id)
        
        if len(result) != len(self.tasks):
            raise ValueError("Cycle detected in DAG")
        
        return result
    
    def validate(self) -> bool:
        """Validate DAG has no cycles"""
        try:
            self.get_execution_order()
            return True
        except ValueError:
            return False


class Pipeline:
    """Data pipeline executor"""
    
    def __init__(self, dag: DAG):
        self.dag = dag
        self.context: Dict[str, Any] = {}
        self.results: Dict[str, TaskResult] = {}
    
    def run(self, initial_context: Optional[Dict] = None) -> Dict[str, TaskResult]:
        """Execute pipeline"""
        if initial_context:
            self.context.update(initial_context)
        
        execution_order = self.dag.get_execution_order()
        
        print(f"\n{'='*80}")
        print(f"PIPELINE: {self.dag.name}")
        print(f"{'='*80}\n")
        print(f"Execution order: {' → '.join(execution_order)}\n")
        
        for task_id in execution_order:
            task = self.dag.tasks[task_id]
            
            # Check if dependencies succeeded
            if not self._check_dependencies(task):
                result = TaskResult(
                    task_id=task_id,
                    status=TaskStatus.SKIPPED,
                    start_time=datetime.now(),
                    end_time=datetime.now(),
                    error="Dependencies failed"
                )
                self.results[task_id] = result
                print(f"⊘ {task.name} - SKIPPED (dependencies failed)")
                continue
            
            # Execute task
            print(f"▶ {task.name} - RUNNING...")
            result = task.execute(self.context)
            self.results[task_id] = result
            
            # Store output in context
            if result.output is not None:
                self.context[task_id] = result.output
            
            # Print result
            if result.status == TaskStatus.SUCCESS:
                print(f"✓ {task.name} - SUCCESS ({result.duration:.2f}s)")
            else:
                print(f"✗ {task.name} - FAILED: {result.error}")
        
        print(f"\n{'='*80}")
        self._print_summary()
        print(f"{'='*80}\n")
        
        return self.results
    
    def _check_dependencies(self, task: Task) -> bool:
        """Check if all dependencies succeeded"""
        for dep_id in task.dependencies:
            if dep_id not in self.results:
                return False
            if self.results[dep_id].status != TaskStatus.SUCCESS:
                return False
        return True
    
    def _print_summary(self):
        """Print execution summary"""
        total = len(self.results)
        success = sum(1 for r in self.results.values() if r.status == TaskStatus.SUCCESS)
        failed = sum(1 for r in self.results.values() if r.status == TaskStatus.FAILED)
        skipped = sum(1 for r in self.results.values() if r.status == TaskStatus.SKIPPED)
        
        total_duration = sum(r.duration for r in self.results.values())
        
        print(f"\nSUMMARY:")
        print(f"  Total tasks: {total}")
        print(f"  Success: {success}")
        print(f"  Failed: {failed}")
        print(f"  Skipped: {skipped}")
        print(f"  Total duration: {total_duration:.2f}s")


class Scheduler:
    """Schedule pipeline execution"""
    
    def __init__(self):
        self.schedules: List[Dict] = []
        self.running = False
    
    def add_schedule(self, pipeline: Pipeline, cron: str, name: str):
        """Add scheduled pipeline"""
        self.schedules.append({
            'name': name,
            'pipeline': pipeline,
            'cron': cron,
            'last_run': None
        })
    
    def start(self):
        """Start scheduler"""
        self.running = True
        print("Scheduler started")
        
        while self.running:
            now = datetime.now()
            
            for schedule in self.schedules:
                if self._should_run(schedule, now):
                    print(f"\n[{now}] Running scheduled pipeline: {schedule['name']}")
                    schedule['pipeline'].run()
                    schedule['last_run'] = now
            
            time.sleep(60)  # Check every minute
    
    def stop(self):
        """Stop scheduler"""
        self.running = False
        print("Scheduler stopped")
    
    def _should_run(self, schedule: Dict, now: datetime) -> bool:
        """Check if schedule should run"""
        # Simplified cron parsing (supports: @hourly, @daily, @weekly)
        cron = schedule['cron']
        last_run = schedule['last_run']
        
        if last_run is None:
            return True
        
        if cron == '@hourly':
            return (now - last_run) >= timedelta(hours=1)
        elif cron == '@daily':
            return (now - last_run) >= timedelta(days=1)
        elif cron == '@weekly':
            return (now - last_run) >= timedelta(weeks=1)
        
        return False


class PipelineBuilder:
    """Builder for creating pipelines"""
    
    def __init__(self, name: str):
        self.dag = DAG(name)
    
    def add_task(self, task_id: str, name: str, function: Callable,
                 dependencies: Optional[List[str]] = None,
                 **params) -> 'PipelineBuilder':
        """Add task to pipeline"""
        task = Task(
            id=task_id,
            name=name,
            function=function,
            dependencies=dependencies or [],
            params=params
        )
        self.dag.add_task(task)
        return self
    
    def build(self) -> Pipeline:
        """Build pipeline"""
        if not self.dag.validate():
            raise ValueError("Invalid DAG: cycle detected")
        return Pipeline(self.dag)


# Example task functions

def extract_data(context: Dict, source: str) -> Dict:
    """Extract data from source"""
    print(f"  Extracting data from {source}...")
    time.sleep(1)  # Simulate work
    return {'data': [1, 2, 3, 4, 5], 'source': source}


def transform_data(context: Dict, operation: str) -> Dict:
    """Transform data"""
    print(f"  Transforming data with {operation}...")
    data = context.get('extract', {}).get('data', [])
    
    if operation == 'double':
        transformed = [x * 2 for x in data]
    elif operation == 'square':
        transformed = [x ** 2 for x in data]
    else:
        transformed = data
    
    time.sleep(1)  # Simulate work
    return {'data': transformed, 'operation': operation}


def load_data(context: Dict, destination: str) -> Dict:
    """Load data to destination"""
    print(f"  Loading data to {destination}...")
    data = context.get('transform', {}).get('data', [])
    time.sleep(1)  # Simulate work
    return {'loaded': len(data), 'destination': destination}


def validate_data(context: Dict) -> Dict:
    """Validate data quality"""
    print(f"  Validating data...")
    data = context.get('transform', {}).get('data', [])
    
    is_valid = len(data) > 0 and all(isinstance(x, (int, float)) for x in data)
    
    if not is_valid:
        raise ValueError("Data validation failed")
    
    return {'valid': True, 'count': len(data)}


def main():
    """Example usage"""
    # Build pipeline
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
        operation='double'
    )
    
    builder.add_task(
        'validate',
        'Validate Data',
        validate_data,
        dependencies=['transform']
    )
    
    builder.add_task(
        'load',
        'Load Data',
        load_data,
        dependencies=['validate'],
        destination='warehouse'
    )
    
    # Execute pipeline
    pipeline = builder.build()
    results = pipeline.run()
    
    # Check results
    if all(r.status == TaskStatus.SUCCESS for r in results.values()):
        print("Pipeline completed successfully!")
    else:
        print("Pipeline failed!")


if __name__ == "__main__":
    main()
