from abc import ABC, abstractmethod
import typing


class DataProcessor(ABC):
    def __init__(self) -> None:
        self.name: str | None = None
        self.storage: list[tuple[int, str]] = []
        self.total_ingested: int = 0

    @abstractmethod
    def validate(self, data: typing.Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: typing.Any) -> None:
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

    def validate(self, data: typing.Any) -> bool:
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

    def validate(self, data: typing.Any) -> bool:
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

    def validate(self, data: typing.Any) -> bool:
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


class DataStream:
    """
    receives a stream of data (different types)
    route each element to the appropriate data processor
    using polymorphic behavior
    """
    def __init__(self) -> None:
        self.registered: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        """
        registers a new data processor
        """
        self.registered.append(proc)

    def process_stream(self, stream: list[typing.Any]) -> None:
        """
        analyzes each element of the list received and
        sends it to appropriate registered data processor
        """
        for element in stream:
            found = False
            for proc in self.registered:
                if proc.validate(element):
                    proc.ingest(element)
                    found = True
            if not found:
                print("DataStream error -"
                      f" Can't process element in stream: {element}")

    def print_processors_stats(self) -> None:
        """
        prints stream statistics
        """
        print("== DataStream statistics ==")
        if len(self.registered) == 0:
            print("No processor found, no data\n")
            return

        for proc in self.registered:
            print(f"{proc.name or type(proc).__name__}:"
                  f" total {proc.total_ingested} items processed,"
                  f" remaining {len(proc.storage)} on processor")


def main() -> None:
    print("=== Code Nexus - Data Stream ===\n")
    print("Initialize Data Stream...")
    stream = DataStream()
    stream.print_processors_stats()
    print("Registering Numeric Processor\n")
    data_stream = [
        'Hello world',
        [3.14, -1, 2.71],
        [{'log_level': 'WARNING',
          'log_message': 'Telnet access! Use ssh instead'},
         {'log_level': 'INFO',
          'log_message': 'User wil is connected'}],
        42,
        ['Hi', 'five']
        ]
    print("Send first batch of data on stream:", data_stream)
    stream.register_processor(NumericProcessor())
    stream.process_stream(data_stream)
    stream.print_processors_stats()

    print("\nRegistering other data processors")
    print("Send the same batch again\n")
    processors = [TextProcessor(), LogProcessor()]
    for proc in processors:
        stream.register_processor(proc)
    stream.process_stream(data_stream)
    stream.print_processors_stats()


if __name__ == "__main__":
    main()
