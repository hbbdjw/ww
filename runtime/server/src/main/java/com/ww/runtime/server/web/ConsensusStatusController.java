package com.ww.runtime.server.web;

import com.ww.runtime.consensus.RaftNodeBootstrap;
import com.ww.runtime.server.RuntimeProperties;
import com.ww.runtime.server.store.ShadowModeSupport;
import org.apache.ratis.server.protocol.TermIndex;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 共识层状态端点（T4.3 哈希互比门禁的数据源）：
 * {@code GET /rt/consensus/status} 暴露本节点状态机哈希 / term / 领导权。
 *
 * <p>跨节点互比由运维侧完成（deploy-vm-cluster.sh hashcheck：登录各节点取
 * stateHash 逐一比对，不一致即状态机分叉告警）。raft 与 shadow 两种模式
 * 均返回 stateHash，jdbc/memory 模式返回 mode=off。</p>
 */
@RestController
@RequestMapping("/rt/consensus")
public class ConsensusStatusController {

    private final ObjectProvider<RaftNodeBootstrap> raftNode;
    private final ObjectProvider<ShadowModeSupport> shadowSupport;
    private final RuntimeProperties props;

    public ConsensusStatusController(ObjectProvider<RaftNodeBootstrap> raftNode,
                                     ObjectProvider<ShadowModeSupport> shadowSupport,
                                     RuntimeProperties props) {
        this.raftNode = raftNode;
        this.shadowSupport = shadowSupport;
        this.props = props;
    }

    @GetMapping("/status")
    public ResponseEntity<Map<String, Object>> status() {
        Map<String, Object> body = new LinkedHashMap<>();
        RaftNodeBootstrap raft = raftNode.getIfAvailable();
        if (raft != null) {
            body.put("mode", "raft");
            body.put("selfId", props.node().id());
            body.put("leaderReady", raft.isLeaderReady());
            body.put("currentTerm", raft.currentTerm());
            TermIndex lastApplied = raft.stateMachine().getLastAppliedTermIndex();
            body.put("lastAppliedTerm", lastApplied == null ? -1L : lastApplied.getTerm());
            body.put("lastAppliedIndex", lastApplied == null ? -1L : lastApplied.getIndex());
            body.put("stateHash", raft.stateMachine().stateHash());
            return ResponseEntity.ok(body);
        }
        ShadowModeSupport shadow = shadowSupport.getIfAvailable();
        if (shadow != null) {
            body.put("mode", "shadow");
            body.put("selfId", props.node().id());
            body.putAll(shadow.status());
            return ResponseEntity.ok(body);
        }
        body.put("mode", "off");
        body.put("store", props.store());
        return ResponseEntity.ok(body);
    }
}
