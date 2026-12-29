.PHONY: all build test clean bench run-cli run-server verify test-fast replay-check-test replay-check-source-test

all: build test

build:
	dotnet build Spindle.sln -c Release

test: replay-check-test
	dotnet test Spindle.sln -c Release --verbosity normal

test-fast:
	dotnet test Spindle.sln -c Debug

verify: build test

clean:
	dotnet clean Spindle.sln
	rm -rf bin obj TestResults

bench:
	dotnet run -c Release --project benchmarks/Spindle.Benchmarks

run-cli:
	dotnet run -c Release --project src/Spindle.Cli

run-server:
	dotnet run -c Release --project src/Spindle.Server

demo:
	dotnet run -c Release --project src/Spindle.Cli -- demo

worker:
	python3 clients/python/example_worker.py

replay-check-test:
	dotnet build src/Spindle.ReplayCheck/Spindle.ReplayCheck.fsproj -c Release
	python3 tests/test_replay_check.py src/Spindle.ReplayCheck/bin/Release/net9.0/Spindle.ReplayCheck.dll

replay-check-source-test:
	python3 tools/package_replay_check.py --acceptance
