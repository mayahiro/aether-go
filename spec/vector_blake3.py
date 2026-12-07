"""Unkeyed BLAKE3 for the portable format vector generators."""
import struct

IV = [0x6A09E667, 0xBB67AE85, 0x3C6EF372, 0xA54FF53A,
      0x510E527F, 0x9B05688C, 0x1F83D9AB, 0x5BE0CD19]
PERM = [2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8]
MASK = 2**32 - 1


def compress(cv, words, counter, length, flags):
    state = [*cv, *IV[:4], counter & MASK, counter >> 32, length, flags]

    def mix(a, b, c, d, x, y):
        for word, dr, br in ((x, 16, 12), (y, 8, 7)):
            state[a] = (state[a] + state[b] + word) & MASK
            v = state[d] ^ state[a]
            state[d] = (v >> dr | v << (32 - dr)) & MASK
            state[c] = (state[c] + state[d]) & MASK
            v = state[b] ^ state[c]
            state[b] = (v >> br | v << (32 - br)) & MASK

    for _ in range(7):
        for i in range(4):
            mix(i, i+4, i+8, i+12, *words[2*i:2*i+2])
        for i in range(4):
            mix(i, 4+(i+1)%4, 8+(i+2)%4, 12+(i+3)%4, *words[8+2*i:10+2*i])
        words = [words[i] for i in PERM]
    return [a ^ b for a, b in zip(state[:8], state[8:])]


def blake3(data):
    def subtree(data, counter):
        if len(data) > 1024:
            cut = 1024 << (((len(data)-1)//1024).bit_length()-1)
            children = compress(*subtree(data[:cut], counter)) + compress(*subtree(data[cut:], counter+cut//1024))
            return IV, children, 0, 64, 4
        cv = IV
        for pos in range(0, max(1, len(data)), 64):
            block = data[pos:pos+64]
            args = (cv, struct.unpack("<16I", block.ljust(64, b"\0")), counter, len(block))
            flags = int(pos == 0)
            if pos+64 >= len(data):
                return (*args, flags | 2)
            cv = compress(*args, flags)

    cv, block, count, length, flags = subtree(data, 0)
    return struct.pack("<8I", *compress(cv, block, count, length, flags | 8))
