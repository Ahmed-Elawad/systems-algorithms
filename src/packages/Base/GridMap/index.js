
class GridMap {
    constructor(xs, ys, zs) {
        this.xs = xs;
        this.ys = ys;
        this.zs = zs;
        this.grid = Array.from({length: xs}, () => [Array.from({length: ys})]);
    }
}

export { GridMap };