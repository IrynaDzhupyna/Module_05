from abc import ABC, abstractmethod
from typing import Any


class DataProcessor(ABC):
    def __init__(self) -> None:
        self.storage: list[tuple[int, str]] = []
        self.ingest_counter: int = 0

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
    """ int | float | list[int | float] """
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
            self.storage.append((self.ingest_counter, str(data)))
            self.ingest_counter += 1
        elif isinstance(data, list):
            for element in data:
                self.storage.append((self.ingest_counter, str(element)))
                self.ingest_counter += 1


class TextProcessor(DataProcessor):
    """ str or list[str] """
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
            self.storage.append((self.ingest_counter, data))
            self.ingest_counter += 1
        elif isinstance(data, list):
            for element in data:
                self.storage.append((self.ingest_counter, element))
                self.ingest_counter += 1


class LogProcessor(DataProcessor):
    """ dict[str, str] or list[dict[str, str]] """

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
                (self.ingest_counter, ": ".join(data.values())))
            self.ingest_counter += 1

        elif isinstance(data, list):
            for element in data:
                self.ingest(element)


def main() -> None:
    print("=== Code Nexus - Data Processor ===")
    print("\nTesting Numeric Processor...")
    num = NumericProcessor()

    list_to_check = [42, "Hello"]
    for element in list_to_check:
        print(f"Trying to validate input '{element}':", num.validate(element))

    string = "foo"
    print(f"Test invalid ingestion of string '{string}'"
          "without prior validation:")
    # mypy error expected for the following line,
    #   since ingest expects int | float | list[int | float]
    #   and we are passing a string
    try:
        num.ingest(string)
    except TypeError as e:
        print(f"{e}")

    num_list = [1, 2, 3, 4, 5]
    print("Processing data:", num_list)
    for element in num_list:
        num.ingest(element)
    print("Extracting 3 values...")
    for i in range(3):
        print(f"Numeric value {i}:", num.output()[1])

    print("\nTesting Text Processor...")
    text = TextProcessor()

    to_validate = 42
    print(f"Trying to validate input {to_validate}:",
          text.validate(to_validate))

    text_list = ["Hello", "Nexus", "World"]
    print("Processing data: ", text_list)
    for element in text_list:
        text.ingest(element)
    print("Extracting 1 value...")
    for i in range(1):
        print(f"Text value {i}: ", text.output()[1])

    print("\nTesting Log Processor...")
    log = LogProcessor()

    print("Trying to validate input 'Hello':", log.validate("Hello"))
    log_data = [{'log_level': 'NOTICE', 'log_message': 'Connection to server'},
                {'log_level': 'ERROR', 'log_message': 'Unauthorized access!!'}]
    print("Processing data: ", log_data)
    log.ingest(log_data)
    print("Extracting 2 values...")
    for i in range(2):
        print(f"Log entry {i}:", log.output()[1])


if __name__ == "__main__":
    main()
