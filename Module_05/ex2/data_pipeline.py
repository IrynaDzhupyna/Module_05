from abc import ABC, abstractmethod
from typing import Any, Protocol


class DataProcessor(ABC):
    def __init__(self) -> None:
        self.name: str | None = None
        self.storage: list[tuple[int, str]] = []
        self.total_ingested: int = 0

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass

    def output(self) -> tuple[int, str]:
        if len(self.storage) == 0:
            raise IndexError("Storage is empty nothing to remove")
        return self.storage.pop(0)


class NumericProcessor(DataProcessor):
    """ int | float | list[int | float] """
    def __init__(self) -> None:
        super().__init__()
        self.name = "Numeric Processor"

    def validate(self, data: Any) -> bool:
        if isinstance(data, (int, float)):
            return True
        elif isinstance(data, list):
            return all(isinstance(x, (int, float)) for x in data)
        return False

    def ingest(self, data: int | float | list[int | float]) -> None:
        if not self.validate(data):
            raise TypeError("Got exception: Improper numeric data")

        if isinstance(data, (int, float)):
            self.storage.append((self.total_ingested, str(data)))
            self.total_ingested += 1
        elif isinstance(data, list):
            for element in data:
                self.storage.append((self.total_ingested, str(element)))
                self.total_ingested += 1


class TextProcessor(DataProcessor):
    """ str or list[str] """
    def __init__(self) -> None:
        super().__init__()
        self.name = "Text Processor"

    def validate(self, data: Any) -> bool:
        if isinstance(data, str):
            return True
        elif isinstance(data, list):
            return all(isinstance(x, str) for x in data)
        return False

    def ingest(self, data: str | list[str]) -> None:
        if not self.validate(data):
            raise TypeError("Got exception: Improper text data")
        if isinstance(data, str):
            self.storage.append((self.total_ingested, data))
            self.total_ingested += 1
        elif isinstance(data, list):
            for element in data:
                self.storage.append((self.total_ingested, element))
                self.total_ingested += 1


class LogProcessor(DataProcessor):
    """ dict[str, str] or list[dict[str, str]] """
    def __init__(self) -> None:
        super().__init__()
        self.name = "Log Processor"

    def validate(self, data: Any) -> bool:
        if isinstance(data, dict):
            return all(
                isinstance(k, str) and isinstance(v, str)
                for k, v in data.items())
        elif isinstance(data, list):
            return all(self.validate(element) for element in data)
        return False

    def ingest(self, data: dict[str, str] | list[dict[str, str]]) -> None:
        if not self.validate(data):
            raise TypeError("Got exception: Improper log data")

        if isinstance(data, dict):
            self.storage.append(
                (self.total_ingested, ": ".join(data.values())))
            self.total_ingested += 1

        elif isinstance(data, list):
            for element in data:
                self.ingest(element)


class ExportPlugin(Protocol):
    """
        We mark ExportPlugin as a contract
        by using Protocol class from typing module.
    """
    def process_output(self, data: list[tuple[int, str]]) -> None:
        """
        constraint for each export plugin:
            data should be a list of tuples
            that matches the return value of output() from DataProcessor class
            tuple[int, str]
        """
        pass


class CSVExportPlugin:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        """build a CSV string and print it"""
        values = []
        for element in data:
            _, value = element
            values.append(value)
        result = ",".join(values)
        print("CSV Output:")
        print(result)


class JSONExportPlugin:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        """build a JSON string and print it"""
        strings = []
        for element in data:
            key, value = element
            piece = f'"item_{key}": "{value}"'
            strings.append(piece)
        result = ", ".join(strings)
        print("JSON Output:")
        print("{" + result + "}")


class DataStream:
    """
    receives a stream of data (different types)
    route each element to the appropriate data processor
    using polymorphic behavior
    """
    def __init__(self) -> None:
        self.processors: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self.processors.append(proc)

    def process_stream(self, stream: list[Any]) -> None:
        for element in stream:
            for proc in self.processors:
                if proc.validate(element):
                    proc.ingest(element)
                    break
            else:
                print("DataStream error - "
                      f"Can't process element in stream: {element}")

    def output_pipeline(self, nb: int, plugin: ExportPlugin) -> None:
        for element in self.processors:
            collected = []
            for _ in range(nb):
                if not element.storage:
                    break
                collected.append(element.output())
            plugin.process_output(collected)

    def print_processors_stats(self) -> None:
        print("== DataStream statistics ==")
        if not self.processors:
            print("No processor found, no data")
        for element in self.processors:
            print(f"{element.name}: total {element.total_ingested}"
                  f" items processed, remaining {len(element.storage)}"
                  " on processor")


def main() -> None:
    print("=== Code Nexus - Data Pipeline ===")
    print("\nInitialize Data Stream...\n")
    stream = DataStream()
    stream.print_processors_stats()

    print("Registering Processors")
    stream.register_processor(NumericProcessor())
    stream.register_processor(TextProcessor())
    stream.register_processor(LogProcessor())

    first_data = [
            'Hello world',
            [3.14, -1, 2.71],
            [{
                'log_level': 'WARNING',
                'log_message': 'Telnet access! Use ssh instead'},
             {'log_level': 'INFO', 'log_message': 'User wil is connected'}],
            42,
            ['Hi', 'five']]
    print(f"Send first batch of data on stream: {first_data}\n")
    stream.process_stream(first_data)
    stream.print_processors_stats()
    print("Send 3 processed data from each processor to CSV plugin:")
    stream.output_pipeline(3, CSVExportPlugin())
    stream.print_processors_stats()
    second_data = [21,
                   ['I love AI', 'LLMs are wonderful', 'Stay healthy'],
                   [
                       {'log_level': 'ERROR',
                        'log_message': '500 server crash'},
                       {'log_level': 'NOTICE',
                        'log_message': 'Certificate expires in 10 days'}
                       ],
                   [32, 42, 64, 84, 128, 168],
                   'World hello']
    print(f"\nSend another batch of data: {second_data}\n")
    stream.process_stream(second_data)
    stream.print_processors_stats()
    print("Send 5 processed data from each processor to a JSON plugin:")
    stream.output_pipeline(5, JSONExportPlugin())
    stream.print_processors_stats()


if __name__ == "__main__":
    main()
