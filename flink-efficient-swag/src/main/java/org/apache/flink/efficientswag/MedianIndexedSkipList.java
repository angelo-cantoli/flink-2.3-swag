package org.apache.flink.efficientswag;

import org.apache.flink.api.java.tuple.Tuple5;

import java.util.Random;

// 0- based indexable skip list.

/**
 * This code from
 * https://github.com/AhmadElsagheer/Competitive-programming-library/blob/master/data_structures/IndexableSkipList.java
 *
 * @param <E>
 */
public class MedianIndexedSkipList {

    class Node {
        Tuple5<String, String, String, Double, Long> value;
        int level;
        int length;
        Node next;
        Node down;

        public Node(
                Tuple5<String, String, String, Double, Long> val,
                int lvl,
                int ps,
                Node nxt,
                Node dwn) {
            value = val;
            level = lvl;
            length = ps;
            next = nxt;
            down = dwn;
        }
    }

    static final double p = 0.5;

    Node head;
    Random rand;
    int size;

    public MedianIndexedSkipList() {
        head = new Node(null, 0, -1, null, null);
        rand = new Random();
        size = 0;
    }

    public int randomizeLevel() {
        int level = 0;
        while (level <= head.level && rand.nextDouble() < p) ++level;
        return level;
    }

    public Tuple5<String, String, String, Double, Long> remove(int index) {
        if (index < 0 || index >= size) return null;
        Tuple5<String, String, String, Double, Long> removed = null;
        int cur_pos = -1;
        Node cur = head;
        while (cur != null) {
            if (cur.next != null && cur_pos + cur.length < index) {
                cur_pos += cur.length;
                cur = cur.next;
            } else {
                cur.length--;
                if (cur_pos + cur.length + 1 == index && cur.next != null) {
                    removed = cur.next.value;
                    cur.length += (cur.next.length == -1 ? 0 : cur.next.length);
                    cur.next = cur.next.next;
                }
                cur = cur.down;
            }
        }
        --size;
        if (size == 0) {
            head = new Node(null, 0, -1, null, null);
        }
        return removed;
    }

    public boolean add(Tuple5<String, String, String, Double, Long> val, int index) {
        if (index < 0 || index > size) return false;

        int level = randomizeLevel();
        if (level > head.level) head = new Node(null, level, index, null, head);

        int cur_pos = -1;
        Node cur = head, last = null;
        while (cur != null) {
            if (cur.next != null && cur_pos + cur.length < index) {
                cur_pos += cur.length;
                cur = cur.next;
            } else {
                cur.length++;
                if (cur.level <= level) {
                    Node toAdd = new Node(val, cur.level, 0, cur.next, null);

                    toAdd.length = cur.length - (index - cur_pos);
                    cur.length = index - cur_pos;

                    if (last != null) last.down = toAdd;
                    cur.next = toAdd;
                    last = toAdd;
                }
                cur = cur.down;
            }
        }
        ++size;
        return true;
    }

    // for sorted DS
    public boolean add(Tuple5<String, String, String, Double, Long> val) {
        int index = getIndex(val);
        if (index < 0 || index > size) return false;

        int level = randomizeLevel();
        if (level > head.level) head = new Node(null, level, index, null, head);

        int cur_pos = -1;
        Node cur = head, last = null;
        while (cur != null) {
            if (cur.next != null && cur_pos + cur.length < index) {
                cur_pos += cur.length;
                cur = cur.next;
            } else {
                cur.length++;
                if (cur.level <= level) {
                    Node toAdd = new Node(val, cur.level, 0, cur.next, null);

                    toAdd.length = cur.length - (index - cur_pos);
                    cur.length = index - cur_pos;

                    if (last != null) last.down = toAdd;
                    cur.next = toAdd;
                    last = toAdd;
                }
                cur = cur.down;
            }
        }
        ++size;
        return true;
    }

    public int getIndex(Tuple5<String, String, String, Double, Long> val) {
        Node cur = head;
        int cur_pos = -1;
        while (cur != null) {
            Node next = cur.next;
            if (next == null || next.value.f3.compareTo(val.f3) > 0) cur = cur.down;
            else {
                cur_pos += cur.length;
                cur = cur.next;
            }
        }
        return cur_pos + 1;
    }

    public Tuple5<String, String, String, Double, Long> get(int index) {
        if (index < 0 || index >= size) return null;
        Node cur = head;
        int cur_pos = -1;
        while (cur != null) {
            if (cur_pos == index) return cur.value;
            if (cur.next == null || cur_pos + cur.length > index) cur = cur.down;
            else {
                cur_pos += cur.length;
                cur = cur.next;
            }
        }
        return null;
    }

    public void print() {

        Node first = head;
        while (first != null) {
            Node cur = first;
            System.out.print(first.level + " ");
            while (cur != null) {
                System.out.print("[" + cur.value + " " + cur.length + "] ");
                cur = cur.next;
            }
            System.out.println();
            first = first.down;
        }
    }

    public Tuple5<String, String, String, Double, Long> median() {

        if (this.size % 2 == 0) {
            // even
            Tuple5<String, String, String, Double, Long> val1 = this.get(this.size / 2 - 1);
            Tuple5<String, String, String, Double, Long> val2 = this.get(this.size / 2);
            double avg = (val1.f3 + val2.f3) / 2;

            Tuple5<String, String, String, Double, Long> res =
                    new Tuple5<String, String, String, Double, Long>();
            res.f0 = val1.f0;
            res.f1 = val1.f1;
            res.f2 = val1.f2;
            res.f3 = avg;
            return res;
        } else {
            // odd

            return this.get(this.size / 2);
        }
    }

    public static void main(String[] args) {
        MedianIndexedSkipList sl = new MedianIndexedSkipList();
        //        int[] data = {4,2,7,0,9,1,3,7,3,4,5,6,0,2,8};

        Tuple5[] data = {
            new Tuple5("1l", "1", "1", 7d, 2l),
            new Tuple5("1l", "1", "1", 7d, 2l),
            new Tuple5("1l", "1", "1", 7d, 2l)
        };

        //
        for (Tuple5<String, String, String, Double, Long> i : data) {
            sl.add(i);
        }

        System.out.println(sl.median());
    }
}
