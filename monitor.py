"""
Pipeline monitoring and visualization
"""
import json
from typing import Dict, List
from datetime import datetime
from pathlib import Path
from orchestrator import Pipeline, TaskResult, TaskStatus


class PipelineMonitor:
    """Monitor pipeline execution"""
    
    def __init__(self, output_dir: str = './pipeline_logs'):
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
    
    def log_execution(self, pipeline: Pipeline, results: Dict[str, TaskResult]):
        """Log pipeline execution"""
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        log_file = self.output_dir / f"{pipeline.dag.name}_{timestamp}.json"
        
        log_data = {
            'pipeline': pipeline.dag.name,
            'timestamp': datetime.now().isoformat(),
            'tasks': [
                {
                    'id': result.task_id,
                    'status': result.status.value,
                    'start_time': result.start_time.isoformat(),
                    'end_time': result.end_time.isoformat() if result.end_time else None,
                    'duration': result.duration,
                    'error': result.error
                }
                for result in results.values()
            ]
        }
        
        with open(log_file, 'w') as f:
            json.dump(log_data, f, indent=2)
        
        print(f"✓ Execution log saved: {log_file}")
    
    def generate_report(self, pipeline_name: str) -> str:
        """Generate execution report"""
        logs = list(self.output_dir.glob(f"{pipeline_name}_*.json"))
        
        if not logs:
            return "No execution logs found"
        
        # Load all logs
        executions = []
        for log_file in sorted(logs):
            with open(log_file, 'r') as f:
                executions.append(json.load(f))
        
        # Generate report
        report = [f"# Pipeline Report: {pipeline_name}\n"]
        report.append(f"Total executions: {len(executions)}\n")
        
        # Success rate
        success_count = sum(
            1 for exec in executions 
            if all(t['status'] == 'success' for t in exec['tasks'])
        )
        success_rate = (success_count / len(executions)) * 100
        report.append(f"Success rate: {success_rate:.1f}%\n")
        
        # Average duration
        avg_duration = sum(
            sum(t['duration'] for t in exec['tasks'])
            for exec in executions
        ) / len(executions)
        report.append(f"Average duration: {avg_duration:.2f}s\n")
        
        # Recent executions
        report.append("\n## Recent Executions\n")
        for exec in executions[-5:]:
            status = "✓" if all(t['status'] == 'success' for t in exec['tasks']) else "✗"
            report.append(f"- {status} {exec['timestamp']}\n")
        
        return ''.join(report)


class PipelineVisualizer:
    """Visualize pipeline DAG"""
    
    @staticmethod
    def generate_mermaid(pipeline: Pipeline) -> str:
        """Generate Mermaid diagram"""
        lines = ["```mermaid", "graph TD"]
        
        # Add nodes
        for task_id, task in pipeline.dag.tasks.items():
            lines.append(f"    {task_id}[{task.name}]")
        
        # Add edges
        for task_id, task in pipeline.dag.tasks.items():
            for dep in task.dependencies:
                lines.append(f"    {dep} --> {task_id}")
        
        lines.append("```")
        return '\n'.join(lines)
    
    @staticmethod
    def generate_html(pipeline: Pipeline, results: Dict[str, TaskResult]) -> str:
        """Generate HTML visualization"""
        html = """<!DOCTYPE html>
<html>
<head>
    <title>Pipeline Visualization</title>
    <style>
        body { font-family: Arial, sans-serif; margin: 20px; background: #f5f5f5; }
        .container { max-width: 1200px; margin: 0 auto; background: white; padding: 30px; }
        h1 { color: #333; }
        .task { 
            padding: 20px; 
            margin: 10px 0; 
            border-radius: 8px; 
            border-left: 4px solid #ddd;
        }
        .task.success { border-left-color: #4CAF50; background: #f1f8f4; }
        .task.failed { border-left-color: #f44336; background: #fef1f0; }
        .task.skipped { border-left-color: #ff9800; background: #fff8f0; }
        .task-header { display: flex; justify-content: space-between; align-items: center; }
        .task-name { font-weight: bold; font-size: 1.2em; }
        .task-status { padding: 5px 15px; border-radius: 15px; font-size: 0.9em; }
        .status-success { background: #4CAF50; color: white; }
        .status-failed { background: #f44336; color: white; }
        .status-skipped { background: #ff9800; color: white; }
        .task-details { margin-top: 10px; color: #666; }
    </style>
</head>
<body>
    <div class="container">
        <h1>Pipeline: """ + pipeline.dag.name + """</h1>
        <p>Executed: """ + datetime.now().strftime('%Y-%m-%d %H:%M:%S') + """</p>
"""
        
        for task_id, result in results.items():
            task = pipeline.dag.tasks[task_id]
            status_class = result.status.value
            
            html += f"""
        <div class="task {status_class}">
            <div class="task-header">
                <div class="task-name">{task.name}</div>
                <div class="task-status status-{status_class}">{result.status.value.upper()}</div>
            </div>
            <div class="task-details">
                Duration: {result.duration:.2f}s
"""
            if result.error:
                html += f"<br>Error: {result.error}"
            
            html += """
            </div>
        </div>
"""
        
        html += """
    </div>
</body>
</html>
"""
        return html


def main():
    """Example monitoring usage"""
    from orchestrator import PipelineBuilder, extract_data, transform_data, load_data
    
    # Build pipeline
    builder = PipelineBuilder("Example Pipeline")
    builder.add_task('extract', 'Extract', extract_data, source='db')
    builder.add_task('transform', 'Transform', transform_data, dependencies=['extract'], operation='double')
    builder.add_task('load', 'Load', load_data, dependencies=['transform'], destination='warehouse')
    
    pipeline = builder.build()
    
    # Execute with monitoring
    monitor = PipelineMonitor()
    results = pipeline.run()
    monitor.log_execution(pipeline, results)
    
    # Generate visualizations
    visualizer = PipelineVisualizer()
    
    # Mermaid diagram
    mermaid = visualizer.generate_mermaid(pipeline)
    print("\nMermaid Diagram:")
    print(mermaid)
    
    # HTML report
    html = visualizer.generate_html(pipeline, results)
    html_file = Path('./pipeline_logs/visualization.html')
    with open(html_file, 'w') as f:
        f.write(html)
    print(f"\n✓ HTML visualization saved: {html_file}")
    
    # Generate report
    report = monitor.generate_report(pipeline.dag.name)
    print("\n" + report)


if __name__ == "__main__":
    main()
