from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, model_validator

Code = Annotated[str, Field(min_length=1, max_length=24, pattern=r"^[A-Z0-9][A-Z0-9-]*$")]
Score = Annotated[int, Field(ge=0, le=100)]
Weight = Annotated[int, Field(ge=0, le=10)]
DIMENSIONS = ("timing", "cleanliness", "terminology")


class Clip(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    code: Code
    timing: Score
    cleanliness: Score
    terminology: Score


class Weights(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    timing: Weight
    cleanliness: Weight
    terminology: Weight

    @model_validator(mode="after")
    def positive_sum(self):
        if not any(getattr(self, field) for field in DIMENSIONS):
            raise ValueError("at least one weight must be positive")
        return self


class Payload(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    recording_batch: Code
    clips: Annotated[list[Clip], Field(min_length=1, max_length=120)]
    weights: Weights
    top_k: Annotated[int, Field(ge=1, le=30)]

    @model_validator(mode="after")
    def validate_search(self):
        if len({clip.code for clip in self.clips}) != len(self.clips):
            raise ValueError("clip codes must be unique")
        if self.top_k > len(self.clips):
            raise ValueError("top_k exceeds the number of clips")
        return self
