---
layout: home
title: OwlAgent
description: Explore the OwlAgent Rust agent SDK, its seven crates, and the workspace you can build today.
hero:
  name: OwlAgent
  text: An embeddable Rust agent harness
  tagline: Build on typed agent primitives today and follow the design for process-local execution, tools, and continuation.
  image:
    src: /favicon.svg
    alt: OwlFoundry crest
  actions:
    - theme: brand
      text: Get started
      link: /guide/getting-started
    - theme: alt
      text: Architecture
      link: /guide/architecture
    - theme: alt
      text: GitHub
      link: https://github.com/owlfoundry/owlagent
features:
  - title: owlagent-core
    details: Shared identifiers, messages, usage, valuation, and error categories.
  - title: owlagent-model
    details: Model contracts, provider adapters, and provider recovery.
  - title: owlagent-storage
    details: Continuation state, immutable objects, and memory boundaries.
  - title: owlagent-envd-client
    details: Client boundary for EIP v1 environments.
  - title: owlagent-harness
    details: Agent composition, run lifecycle, tools, and steering.
  - title: owlagent-stream-protocol
    details: Process-local AG-UI observations and display projection.
  - title: owlagent
    details: A single facade with optional stream protocol and envd features.
---
