# linear list scan queue (o(1) push, o(n) pop)

class ListScanQueue:
    def __init__(self):
        self.data = []  # stores (key, value)
        self.comparisons = 0
        self.max_size = 0

    def __len__(self):
        return len(self.data)

    def push(self, key, value):
        self.data.append((key, value))
        if len(self.data) > self.max_size:
            self.max_size = len(self.data)

    def pop(self):
        if not self.data:
            raise ValueError("queue is empty")

        # scan whole list to find smallest key
        min_idx = 0
        for i in range(1, len(self.data)):
            self.comparisons += 1
            if self.data[i][0] < self.data[min_idx][0]:
                min_idx = i

        val = self.data[min_idx][1]
        self.data[min_idx] = self.data[-1]
        self.data.pop()
        return val
