class PipelineError(Exception):
    code = "pipeline_error"


class DataQualityError(PipelineError):
    code = "data_quality_failed"
