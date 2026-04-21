# AttnProbe

AttnProbe is a feedback-driven framework for LLM-based unit test generation on Java focal methods. It improves iterative test generation through two complementary mechanisms:

- **Coverage-guided code pruning**, which simplifies the code context according to uncovered behaviors and provides a more focused input for the next generation round.
- **Mutation-aware multi-objective iteration**, which coordinates coverage feedback and mutation information to guide subsequent generation beyond coverage alone.

The framework is designed for complex focal methods, where directly feeding long code contexts back to an LLM often leads to low-gain iterations and weak fault-detection effectiveness.

## Overview

<p align="center">
  <img src="Fig/Framework.png" alt="Overall framework of AttnProbe" width="900"/>
</p>

The overall workflow consists of four stages:

1. **Generation and validation**: construct the testing context, invoke the LLM, and validate or repair generated tests.
2. **Coverage analysis**: collect line- and branch-level feedback from executable tests.
3. **Code pruning**: map coverage feedback back to the focal method and prune already-covered or low-value regions.
4. **Dual-feedback coordination**: combine coverage and mutation signals to decide the next-round generation strategy.

Together, these steps form a generate–execute–analyze–refine loop that progressively improves both structural coverage and fault-detection effectiveness.

## Repository Structure

```text
.
├── Fig/                  # figures used in the paper and documentation
├── src/ / scripts/       # core implementation and experiment scripts
├── data/ / results/      # datasets and output artifacts (if included)
└── README.md
```

> The exact directory names may vary slightly across branches or versions, but the repository is organized around the AttnProbe pipeline, experiment configuration, and result reproduction.

## What This Repository Provides

This repository contains the implementation and experimental assets for AttnProbe, including:

- LLM-based unit test generation and repair pipeline
- coverage-guided code pruning
- mutation-aware iterative refinement
- experiment scripts and evaluation artifacts used in the paper

## Citation

If you use this repository or build on this work, please cite the corresponding paper:

```bibtex
@inproceedings{gu2026attnprobe,
  title     = {AttnProbe: Steering LLM Attention for Unit Test Generation via Coverage-Guided Pruning and Mutation Feedback},
  author    = {Siqi Gu and Jiawei Liu and Zhaowei Zong and Quanjun Zhang and Zhenyu Chen},
  year      = {2026}
}
```

## Contact

For questions about the implementation or the paper, please contact the authors through the repository or the email addresses listed in the paper.
