# RelayQ

RelayQ keeps track of background work so a server crash does not silently lose a job. A worker reserves a job for a short time. If it stops responding, another worker can take over.

## Try a simple example

A worker saves a receipt and crashes before reporting success. The next worker tries again. A unique receipt key prevents the second attempt from creating a duplicate.

**[Open the source code and step-by-step demo](https://github.com/devpatel122003/relayq/tree/implementation#run-the-demo)**

The project files live on the `implementation` branch. To download them with Git, run

```bash
git clone --branch implementation https://github.com/devpatel122003/relayq.git
cd relayq
```
