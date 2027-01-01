# How fast the futures and streams are

Measured on January 1 2027 at 4:44 AM PST, on an Intel Core i9-10910 in a Linux container (Docker on a Mac). No other build or test
that uses the lanes' lock ran in the container, but its load average was 7 to 8 throughout, so the machine was not idle. Small
differences mean nothing; the raw numbers show the spread.

- **ours, rustc** and **ours, Rattle** are this library, built by `cargo build --release` (rustc 1.96.1) and by Rattle's O3 (commit
  `3237c1496`). The Rattle program is built with `proved = False`, as its rule says, from the sources that `bazel build` proves.
- **futures-util 0.3.34** is built by `cargo build --release`, and keeps futures in place where this library puts each in a box.
- **by77er** is `async_kit` of https://github.com/by77er/rattle-async, commit `9760a3c` (Apache-2.0), built by Rattle the same way. It has
  `join` and `select`, and none of the others. Its `select` drops the other future and asks the two in turns.

Times are microseconds for a whole round, the median of 7 runs, each itself the median of 15 rounds. Lower is better. A future here is pending
0 to 4 times and wakes its task each time. A round of

- `join` and `select` is 20,000 pairs;
- `join_all-10` is 2,000 times 10 futures, and `join_all-1000` 20 times 1,000;
- `buffered-4` and `buffered-100` is one stream of 20,000 futures, with that limit;
- `items` is 200,000 numbers through `iter`, `map`, `chain` and `next`.

| What | futures-util 0.3.34, rustc | ours, rustc | ours, Rattle | by77er, Rattle |
|---|---|---|---|---|
| join | 1547 | 2228 | 987 | 393 |
| select | 1269 | 1271 | 301 | 296 |
| join_all-10 | 1059 | 1566 | 531 |  |
| join_all-1000 | 6282 | 4055 | 1639 |  |
| buffered-4 | 5569 | 1637 | 677 |  |
| buffered-100 | 5469 | 4028 | 1861 |  |
| items | 167 | 215 | 345 |  |

Where this library loses:

- `join`: by77er's takes 60% less time, as it needs no boxes. `select` is a tie.
- `items`: futures-util takes half the time of ours with Rattle, and 22% less than ours with rustc.
- With rustc, futures-util also takes about 30% less time for `join` and `join_all-10`.

```sh
RATTLE=/path/to/rattle/rattle OUT=/some/folder ./run.sh build
OUT=/some/folder ./run.sh measure
```

The other library needs `EXTRA="by77er"` and its own program in `OUT`, as `futures-by77er`.

## Raw numbers

Run, what, program, median and least nanoseconds of a round, and a sum of the results. It is the same for all programs, but for by77er's `select`, which asks the two futures in turns.

```text
1 join original-rustc 1578045 1528520 014b4f667ef3d2a0
1 join ours-rustc 2731003 2255195 014b4f667ef3d2a0
1 join ours-rattle 987017 940972 014b4f667ef3d2a0
1 join by77er 727545 678537 014b4f667ef3d2a0
1 select original-rustc 1338357 1279845 4d14fafe7e56fb80
1 select ours-rustc 1497310 1271385 4d14fafe7e56fb80
1 select ours-rattle 304796 285695 4d14fafe7e56fb80
1 select by77er 327101 304706 08d0b6be7e0fb730
1 join_all-10 original-rustc 1103220 1049030 93a88f1ebd69a4e0
1 join_all-10 ours-rustc 1924964 1564953 93a88f1ebd69a4e0
1 join_all-10 ours-rattle 561983 533763 93a88f1ebd69a4e0
1 join_all-1000 original-rustc 6445320 6340721 705d2f173f528090
1 join_all-1000 ours-rustc 4108790 4059208 705d2f173f528090
1 join_all-1000 ours-rattle 2411159 1727155 705d2f173f528090
1 buffered-4 original-rustc 6109752 5503954 f88a85ba38f7b500
1 buffered-4 ours-rustc 1822415 1646585 f88a85ba38f7b500
1 buffered-4 ours-rattle 676894 644716 f88a85ba38f7b500
1 buffered-100 original-rustc 5864897 5663239 f88a85ba38f7b500
1 buffered-100 ours-rustc 4193537 4065164 f88a85ba38f7b500
1 buffered-100 ours-rattle 1910270 1867999 f88a85ba38f7b500
1 items original-rustc 210629 172499 4063eacd9e7f9ca0
1 items ours-rustc 269842 218358 4063eacd9e7f9ca0
1 items ours-rattle 390341 381944 4063eacd9e7f9ca0
2 join original-rustc 1591636 1528775 014b4f667ef3d2a0
2 join ours-rustc 2319440 2260815 014b4f667ef3d2a0
2 join ours-rattle 1313866 1054079 014b4f667ef3d2a0
2 join by77er 406197 363428 014b4f667ef3d2a0
2 select original-rustc 1317472 1251208 4d14fafe7e56fb80
2 select ours-rustc 1526836 1277389 4d14fafe7e56fb80
2 select ours-rattle 301394 285679 4d14fafe7e56fb80
2 select by77er 305586 273023 08d0b6be7e0fb730
2 join_all-10 original-rustc 1114881 1079073 93a88f1ebd69a4e0
2 join_all-10 ours-rustc 1575538 1518172 93a88f1ebd69a4e0
2 join_all-10 ours-rattle 552040 509170 93a88f1ebd69a4e0
2 join_all-1000 original-rustc 6500281 6335754 705d2f173f528090
2 join_all-1000 ours-rustc 4274763 4022001 705d2f173f528090
2 join_all-1000 ours-rattle 1794563 1586645 705d2f173f528090
2 buffered-4 original-rustc 5569226 5241551 f88a85ba38f7b500
2 buffered-4 ours-rustc 1637152 1558998 f88a85ba38f7b500
2 buffered-4 ours-rattle 692532 658527 f88a85ba38f7b500
2 buffered-100 original-rustc 5504855 5408382 f88a85ba38f7b500
2 buffered-100 ours-rustc 4040823 3928161 f88a85ba38f7b500
2 buffered-100 ours-rattle 1863252 1793391 f88a85ba38f7b500
2 items original-rustc 168174 167184 4063eacd9e7f9ca0
2 items ours-rustc 212040 211731 4063eacd9e7f9ca0
2 items ours-rattle 346800 345001 4063eacd9e7f9ca0
3 join original-rustc 1524178 1481671 014b4f667ef3d2a0
3 join ours-rustc 2243465 2179536 014b4f667ef3d2a0
3 join ours-rattle 974684 911598 014b4f667ef3d2a0
3 join by77er 392722 353254 014b4f667ef3d2a0
3 select original-rustc 1374733 1188985 4d14fafe7e56fb80
3 select ours-rustc 1270971 1226541 4d14fafe7e56fb80
3 select ours-rattle 349064 277465 4d14fafe7e56fb80
3 select by77er 518591 327514 08d0b6be7e0fb730
3 join_all-10 original-rustc 1048657 1033644 93a88f1ebd69a4e0
3 join_all-10 ours-rustc 1565686 1484590 93a88f1ebd69a4e0
3 join_all-10 ours-rattle 537026 502182 93a88f1ebd69a4e0
3 join_all-1000 original-rustc 6223536 6141875 705d2f173f528090
3 join_all-1000 ours-rustc 4007746 3911214 705d2f173f528090
3 join_all-1000 ours-rattle 1606553 1547859 705d2f173f528090
3 buffered-4 original-rustc 5815086 5328875 f88a85ba38f7b500
3 buffered-4 ours-rustc 1596514 1549830 f88a85ba38f7b500
3 buffered-4 ours-rattle 691593 635984 f88a85ba38f7b500
3 buffered-100 original-rustc 5619587 5437662 f88a85ba38f7b500
3 buffered-100 ours-rustc 4027977 3952132 f88a85ba38f7b500
3 buffered-100 ours-rattle 1860302 1789674 f88a85ba38f7b500
3 items original-rustc 210439 167264 4063eacd9e7f9ca0
3 items ours-rustc 230258 211863 4063eacd9e7f9ca0
3 items ours-rattle 344535 341226 4063eacd9e7f9ca0
4 join original-rustc 1533642 1481933 014b4f667ef3d2a0
4 join ours-rustc 2224408 2184156 014b4f667ef3d2a0
4 join ours-rattle 1020038 923554 014b4f667ef3d2a0
4 join by77er 454018 383809 014b4f667ef3d2a0
4 select original-rustc 1225402 1208978 4d14fafe7e56fb80
4 select ours-rustc 1265691 1236012 4d14fafe7e56fb80
4 select ours-rattle 312945 291556 4d14fafe7e56fb80
4 select by77er 295786 264772 08d0b6be7e0fb730
4 join_all-10 original-rustc 1058912 1018825 93a88f1ebd69a4e0
4 join_all-10 ours-rustc 1653313 1474537 93a88f1ebd69a4e0
4 join_all-10 ours-rattle 530849 501173 93a88f1ebd69a4e0
4 join_all-1000 original-rustc 6281910 6173011 705d2f173f528090
4 join_all-1000 ours-rustc 4092782 3907815 705d2f173f528090
4 join_all-1000 ours-rattle 1638929 1560307 705d2f173f528090
4 buffered-4 original-rustc 5986484 5305979 f88a85ba38f7b500
4 buffered-4 ours-rustc 1695173 1560162 f88a85ba38f7b500
4 buffered-4 ours-rattle 708735 658235 f88a85ba38f7b500
4 buffered-100 original-rustc 5468777 5384860 f88a85ba38f7b500
4 buffered-100 ours-rustc 4157143 3915534 f88a85ba38f7b500
4 buffered-100 ours-rattle 1860595 1785823 f88a85ba38f7b500
4 items original-rustc 167313 167176 4063eacd9e7f9ca0
4 items ours-rustc 211964 211854 4063eacd9e7f9ca0
4 items ours-rattle 345650 341628 4063eacd9e7f9ca0
5 join original-rustc 1566129 1496889 014b4f667ef3d2a0
5 join ours-rustc 2214733 2181561 014b4f667ef3d2a0
5 join ours-rattle 1200440 949273 014b4f667ef3d2a0
5 join by77er 384378 348220 014b4f667ef3d2a0
5 select original-rustc 1268953 1215041 4d14fafe7e56fb80
5 select ours-rustc 1410912 1214724 4d14fafe7e56fb80
5 select ours-rattle 292547 275971 4d14fafe7e56fb80
5 select by77er 295791 265319 08d0b6be7e0fb730
5 join_all-10 original-rustc 1079348 1037987 93a88f1ebd69a4e0
5 join_all-10 ours-rustc 1530599 1496146 93a88f1ebd69a4e0
5 join_all-10 ours-rattle 514961 500426 93a88f1ebd69a4e0
5 join_all-1000 original-rustc 6299159 6158940 705d2f173f528090
5 join_all-1000 ours-rustc 4054734 3919852 705d2f173f528090
5 join_all-1000 ours-rattle 1657393 1596245 705d2f173f528090
5 buffered-4 original-rustc 5517537 5123114 f88a85ba38f7b500
5 buffered-4 ours-rustc 1701713 1500585 f88a85ba38f7b500
5 buffered-4 ours-rattle 661289 619769 f88a85ba38f7b500
5 buffered-100 original-rustc 5445749 5262907 f88a85ba38f7b500
5 buffered-100 ours-rustc 3957247 3807772 f88a85ba38f7b500
5 buffered-100 ours-rattle 1805601 1741166 f88a85ba38f7b500
5 items original-rustc 162355 162269 4063eacd9e7f9ca0
5 items ours-rustc 214631 205465 4063eacd9e7f9ca0
5 items ours-rattle 334191 332367 4063eacd9e7f9ca0
6 join original-rustc 1547495 1453418 014b4f667ef3d2a0
6 join ours-rustc 2227871 2074453 014b4f667ef3d2a0
6 join ours-rattle 915371 857955 014b4f667ef3d2a0
6 join by77er 377497 332304 014b4f667ef3d2a0
6 select original-rustc 1169629 1140555 4d14fafe7e56fb80
6 select ours-rustc 1179355 1156104 4d14fafe7e56fb80
6 select ours-rattle 275638 261039 4d14fafe7e56fb80
6 select by77er 281081 252581 08d0b6be7e0fb730
6 join_all-10 original-rustc 1008807 982155 93a88f1ebd69a4e0
6 join_all-10 ours-rustc 1415613 1389097 93a88f1ebd69a4e0
6 join_all-10 ours-rattle 487333 467119 93a88f1ebd69a4e0
6 join_all-1000 original-rustc 5937477 5798866 705d2f173f528090
6 join_all-1000 ours-rustc 3835491 3675453 705d2f173f528090
6 join_all-1000 ours-rattle 1516574 1459736 705d2f173f528090
6 buffered-4 original-rustc 5077539 4989152 f88a85ba38f7b500
6 buffered-4 ours-rustc 1520399 1471552 f88a85ba38f7b500
6 buffered-4 ours-rattle 668824 607653 f88a85ba38f7b500
6 buffered-100 original-rustc 5423301 5103970 f88a85ba38f7b500
6 buffered-100 ours-rustc 3802504 3728786 f88a85ba38f7b500
6 buffered-100 ours-rattle 1746283 1685992 f88a85ba38f7b500
6 items original-rustc 158919 157694 4063eacd9e7f9ca0
6 items ours-rustc 248287 203067 4063eacd9e7f9ca0
6 items ours-rattle 324733 321361 4063eacd9e7f9ca0
7 join original-rustc 1422091 1397614 014b4f667ef3d2a0
7 join ours-rustc 2025421 1989955 014b4f667ef3d2a0
7 join ours-rattle 927465 861520 014b4f667ef3d2a0
7 join by77er 353449 323780 014b4f667ef3d2a0
7 select original-rustc 1138715 1108849 4d14fafe7e56fb80
7 select ours-rustc 1150128 1123759 4d14fafe7e56fb80
7 select ours-rattle 269379 254012 4d14fafe7e56fb80
7 select by77er 270746 243215 08d0b6be7e0fb730
7 join_all-10 original-rustc 969085 947950 93a88f1ebd69a4e0
7 join_all-10 ours-rustc 1418874 1356248 93a88f1ebd69a4e0
7 join_all-10 ours-rattle 491588 458842 93a88f1ebd69a4e0
7 join_all-1000 original-rustc 5773219 5620994 705d2f173f528090
7 join_all-1000 ours-rustc 3902175 3579489 705d2f173f528090
7 join_all-1000 ours-rattle 1490684 1432583 705d2f173f528090
7 buffered-4 original-rustc 5057564 4790655 f88a85ba38f7b500
7 buffered-4 ours-rustc 1476492 1442554 f88a85ba38f7b500
7 buffered-4 ours-rattle 605308 574966 f88a85ba38f7b500
7 buffered-100 original-rustc 5227302 4943986 f88a85ba38f7b500
7 buffered-100 ours-rustc 3822131 3584465 f88a85ba38f7b500
7 buffered-100 ours-rattle 2116800 1682659 f88a85ba38f7b500
7 items original-rustc 153545 153291 4063eacd9e7f9ca0
7 items ours-rustc 194256 194133 4063eacd9e7f9ca0
7 items ours-rattle 315387 313571 4063eacd9e7f9ca0
```
