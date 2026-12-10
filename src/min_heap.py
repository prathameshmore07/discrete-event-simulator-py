# binary min-heap priority queue (o(log n) push and pop)

class MinHeapQueue:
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

        # bubble up until heap order is restored
        i = len(self.data) - 1
        while i > 0:
            parent = (i - 1) // 2
            self.comparisons += 1
            if self.data[i][0] < self.data[parent][0]:
                self.data[i], self.data[parent] = self.data[parent], self.data[i]
                i = parent
            else:
                break

    def pop(self):
        if not self.data:
            raise ValueError("queue is empty")
        top = self.data[0][1]
        last = self.data.pop()

        # move last item to root and sift down
        if self.data:
            self.data[0] = last
            i, n = 0, len(self.data)
            while True:
                left = 2 * i + 1
                if left >= n:
                    break
                smallest = left
                right = left + 1
                if right < n:
                    self.comparisons += 1
                    if self.data[right][0] < self.data[left][0]:
                        smallest = right
                self.comparisons += 1
                if self.data[smallest][0] < self.data[i][0]:
                    self.data[i], self.data[smallest] = self.data[smallest], self.data[i]
                    i = smallest
                else:
                    break
        return top
