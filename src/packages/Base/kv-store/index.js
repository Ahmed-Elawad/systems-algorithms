import { v4 as uuidv4 } from "uuid";
import zlib from 'node:zlib';
import { promisify } from 'node:util';

const gzip = promisify(zlib.gzip);
const gunzip = promisify(zlib.gunzip);


const PartitionSchemasAvailable = Object.freeze({
    MAPPING: 'mapping'  
});

const NodeReplicateStrategy = Object.freeze({
    SINGLE_LEADER_FOLLOWER_SYNC: 'SINGLE_LEADER_FOLLOWER_SYNC',
    SINGLE_LEADER_FOLLOWER_ASYNC: 'SINGLE_LEADER_FOLLOWER_ASYNC',
    PEER_TO_PEER_ASYNC: 'PEER_TO_PEER_ASYNC',
    PEER_TO_PEER_SYNC: 'PEER_TO_PEER_SYNC'
});

const DEFAULT_REPLICA_STRAT_CONFIGS = Object.freeze({
    [NodeReplicateStrategy.PEER_TO_PEER_SYNC]: {
        replicateCount: 3,
        type: NodeReplicateStrategy.PEER_TO_PEER_SYNC
    }
});

const DEFAULT_KV_STORE_CONFIG = {
    replicateStrategy: NodeReplicateStrategy.SINGLE_LEADER_FOLLOWER_ASYNC,
    nodes: 5,
    partitionSchema: PartitionSchemasAvailable.MAPPING,
    replicateCount: 3
};


const DEFAULT_IN_MEM_KV_CONFIG = {
    hash: {
        algo: 'md5'
    },
    compressor: zlib.gzipSync,
    decompressor: zlib.gunzipSync
};

class InMemoryKv {
    constructor(config = DEFAULT_IN_MEM_KV_CONFIG){
        this.store = {};
        this.config = config;
    }

     write({key, val}) {
        if (this.config.compressor) {
            this.store[key] = this.config.compressor(Buffer.from(val));
        } else {
            this.store[key] = val;
        }
    }

    read({key}) {
        try {
            if (this.config.compressor) {
                return this.config.decompressor(this.store[key]).toString();
            } else {
                return this.store[key];
            }
        }catch(e) {
            console.log(e)
        }
    }
}

class DBNodeReplicate {

    constructor(db) {
        this._isReading = false;
        this.isWritign = false;
        this.db = db;
    }

    get isReading() {
        return this._isReading;
    }

    set isReading(val) {
        this._isReading = !!val || false;
    }

    read(input) {
        this.isReading = true;
        const res =  this.db.read(input);
        this.isReading = false;
        return res;
    }

    write(input, val) {
        this.isWriting = true;
        const res  = this.db.write(input);
        this.isWriting = false;
        return res;
    }
}

class DbNodeReplicateStrategy {
    constructor(config, nodes) {
        switch(config.type) {
            case NodeReplicateStrategy.SINGLE_LEADER_FOLLOWER_ASYNC:
                this._strat = NodeReplicateStrategy.SINGLE_LEADER_FOLLOWER_ASYNC;
                this._leader = nodes[0];
                this._followers = [...nodes.slice(1)];
                this.reader = 'readAnyFollower';
                this.writer = 'writeToSingleLead';
                this.replicator = 'replicateAsync';
                this._nextFollowerRead = 0;
            case NodeReplicateStrategy.PEER_TO_PEER_SYNC:
                this._strat = NodeReplicateStrategy.PEER_TO_PEER_SYNC;
                this._leader = nodes[0]; 
                this._followers = [...nodes.slice(1)];
                this.reader = 'readAnyFollower';
                this.writer = 'writeToSingleLead';
                this.replicator = 'replicateAsync';
                this._nextFollowerRead = 0;
            default:
                this._strat = NodeReplicateStrategy.SINGLE_LEADER_FOLLOWER_SYNC
        }
    }

    write(inputs) {
        return this[this.writer](inputs)
    }

    read(inputs) {
        return this[this.reader](inputs);
    }

    readAnyFollower(input) {
        let pos = this._nextFollowerRead;
        this._nextFollowerRead = this._nextFollowerRead >= this._followers.length -1 ? 0 : this._nextFollowerRead++;
        return this._followers[pos].read(input);
    }

    writeToSingleLead(input) {
        this._leader.write(input);
        this[this.replicator](input);
    }

    replicateAsync(input) {
        this._followers.forEach((follower) => {
            follower.write(input);
        })
    }

    replicateSync(input) {
        this._followers.forEach(async (follower) => {
            await follower.write(input);
        })
    }
}

class DbNode {
    constructor(numNodes, replicateStrategyConfig) {
        this._nodes = Array.from({length: numNodes}, () => new DBNodeReplicate(new InMemoryKv()));
        this._strat = new DbNodeReplicateStrategy(replicateStrategyConfig, this._nodes);
    }

    get strat() {
        return this._strat;
    }

    write(inputs) {
        return this.strat.write(inputs);
    }

    read(inputs) {
        return this.strat.read(inputs);
    }

}

class KVStore {
    constructor(config = DEFAULT_KV_STORE_CONFIG){
        let {  nodes = 5,  partitionSchema,  replicateCount = 3, replicateStrategy } = config;

        this.nodes = nodes < 1 ? 5 : nodes;
        this._nodes = {};
        
        if (!PartitionSchemasAvailable[partitionSchema]) {
            partitionSchema = PartitionSchemasAvailable.MAPPING;
        }

        this.partitionSchema = partitionSchema;
        switch(partitionSchema) {
            case PartitionSchemasAvailable.MAPPING:
                this.mappingTable = {};
                this.nextNodeIndex = 0;
            default:
                this.mappingTable = {};
        }


        const replicateStrategyConfig = DEFAULT_REPLICA_STRAT_CONFIGS[replicateStrategy] || DEFAULT_REPLICA_STRAT_CONFIGS[NodeReplicateStrategy.PEER_TO_PEER_SYNC];
        
        for (let i = 0; i < nodes; i++) {
            this._nodes[i] = new DbNode(replicateCount, replicateStrategyConfig);
        }

        this.get = function(keys){
            const hashed = this.hashKey(keys);
            return this._nodes[this.mappingTable[hashed]].read({key: hashed});
        };

        this.put = function(keys, val) {
            try {
                const hashed = this.hashKey(keys);
                this._nodes[this.nextNodeIndex].write({key: hashed, val});
                this.mappingTable[hashed] = this.nextNodeIndex;
                this.nextNodeIndex = this.nextNodeIndex >= 4 ? 0 : this.nextNodeIndex++;
                return true;
            } catch(e) {
                return false;
            }
        };        
    }

    hashKey(keys) {
        return keys.join('');
    }


}

const store = new KVStore();
store.put(['key'], 'val');
console.log(store.get(['key']));

export { KVStore }