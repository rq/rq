from collections.abc import Iterable

from redis.client import Pipeline
from redis.exceptions import WatchError

from .job import Job


class Dependency:
    @classmethod
    def get_jobs_with_met_dependencies(cls, jobs: Iterable['Job'], pipeline: Pipeline):
        jobs_with_met_dependencies = []
        jobs_with_unmet_dependencies = []
        # A passed pipeline can still hold the commands that save the jobs, and jobs can depend on each other
        pipeline.execute()
        for job in jobs:
            while True:
                try:
                    pipeline.watch(*[Job.key_for(dependency_id) for dependency_id in job._dependency_ids])
                    # dependencies_are_met() reads this set
                    pipeline.sadd(job.dependencies_key, *job._dependency_ids)
                    dependencies_are_met = job.dependencies_are_met(pipeline=pipeline)
                    # A finished dependency enqueues every job that is registered with it, so register
                    # only jobs that have to wait, and only if no dependency changed since the check
                    pipeline.multi()
                    if not dependencies_are_met:
                        job.register_dependency(pipeline=pipeline)
                    pipeline.execute()
                except WatchError:
                    continue
                break
            if dependencies_are_met:
                jobs_with_met_dependencies.append(job)
            else:
                jobs_with_unmet_dependencies.append(job)
        return jobs_with_met_dependencies, jobs_with_unmet_dependencies
