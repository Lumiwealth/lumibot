"""Research provenance and evidence format. Unperformed experiments have no results."""

from datetime import date
from typing import Literal

from pydantic import Field, HttpUrl, model_validator

from quant_lab.data.models import Record


class ResearchSource(Record):
    title: str = Field(min_length=1)
    url: HttpUrl
    publication_date: date | None = None
    accessed_date: date
    date_basis: Literal["publisher", "estimated", "unknown"]

    @model_validator(mode="after")
    def dates(self):
        if self.date_basis == "unknown" and self.publication_date is not None:
            raise ValueError("Unknown publication date must remain null")
        return self


class ResearchRecord(Record):
    research_id: str = Field(min_length=1)
    topic: str
    status: Literal["draft", "experiment", "validated", "rejected"]
    sources: tuple[ResearchSource, ...] = Field(min_length=1)
    hypothesis: str
    methods: str
    data_versions: tuple[str, ...]
    point_in_time_policy: str
    costs_and_fill_assumptions: str
    limitations: tuple[str, ...]
    results: str | None = None
    experiment_artifacts: tuple[str, ...] = ()

    @model_validator(mode="after")
    def evidence(self):
        if self.status == "validated" and (not self.results or not self.experiment_artifacts):
            raise ValueError("Validation requires results and reproducible experiment artifacts")
        return self
